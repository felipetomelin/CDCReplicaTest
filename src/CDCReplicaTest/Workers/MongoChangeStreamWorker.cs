using System.Text.Json;
using CDCReplicaTest.Models;
using Confluent.Kafka;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Driver;

namespace CDCReplicaTest.Workers;

/// <summary>
/// Worker que escuta o Change Stream do MongoDB e publica eventos no Kafka
/// </summary>
public class MongoChangeStreamWorker : BackgroundService
{
    private readonly IMongoClient _mongoClient;
    private readonly IProducer<string, string> _kafkaProducer;
    private readonly IConfiguration _configuration;
    private readonly ILogger<MongoChangeStreamWorker> _logger;

    public MongoChangeStreamWorker(
        IMongoClient mongoClient,
        IProducer<string, string> kafkaProducer,
        IConfiguration configuration,
        ILogger<MongoChangeStreamWorker> logger)
    {
        _mongoClient = mongoClient;
        _kafkaProducer = kafkaProducer;
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("MongoChangeStreamWorker iniciando...");

        // Delay curto para não bloquear a subida; Change Stream precisa estar ativo antes de inserções
        await Task.Delay(2000, stoppingToken);

        var databaseName = _configuration["MongoDB:Database"] ?? "cdc_test";
        var collectionName = _configuration["MongoDB:Collection"] ?? "products";
        var kafkaTopic = _configuration["Kafka:Topic"] ?? "cdc-events";

        var database = _mongoClient.GetDatabase(databaseName);
        var collection = database.GetCollection<BsonDocument>(collectionName);

        // Pipeline para filtrar operações de interesse
        var pipeline = new EmptyPipelineDefinition<ChangeStreamDocument<BsonDocument>>()
            .Match(change =>
                change.OperationType == ChangeStreamOperationType.Insert ||
                change.OperationType == ChangeStreamOperationType.Update ||
                change.OperationType == ChangeStreamOperationType.Replace ||
                change.OperationType == ChangeStreamOperationType.Delete);

        // Opções com FullDocument para obter o documento completo em updates
        var options = new ChangeStreamOptions
        {
            FullDocument = ChangeStreamFullDocumentOption.UpdateLookup
        };

        _logger.LogInformation(
            "Iniciando Change Stream - Database: {Database}, Collection: {Collection}, Topic: {Topic}",
            databaseName, collectionName, kafkaTopic);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var cursor = await collection.WatchAsync(pipeline, options, stoppingToken);

                await cursor.ForEachAsync(async change =>
                {
                    var t1 = DateTime.UtcNow; // T1: Momento da detecção

                    var cdcEvent = CreateCdcEvent(change, t1, databaseName, collectionName);

                    // Serializa o evento
                    var messageValue = JsonSerializer.Serialize(cdcEvent, new JsonSerializerOptions
                    {
                        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
                    });

                    var kafkaMessage = new Message<string, string>
                    {
                        Key = cdcEvent.DocumentId,
                        Value = messageValue
                    };

                    // Publica no Kafka
                    var deliveryResult = await _kafkaProducer.ProduceAsync(kafkaTopic, kafkaMessage, stoppingToken);

                    // T2: Momento da publicação (após confirmação do Kafka)
                    cdcEvent.T2_KafkaPublishedTime = DateTime.UtcNow;

                    _logger.LogInformation(
                        "Evento CDC publicado - EventId: {EventId}, Operation: {Operation}, DocumentId: {DocumentId}, Partition: {Partition}, Offset: {Offset}",
                        cdcEvent.EventId,
                        cdcEvent.OperationType,
                        cdcEvent.DocumentId,
                        deliveryResult.Partition.Value,
                        deliveryResult.Offset.Value);

                }, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                _logger.LogInformation("MongoChangeStreamWorker cancelado");
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Erro no Change Stream. Reconectando em 5 segundos...");
                await Task.Delay(5000, stoppingToken);
            }
        }

        _logger.LogInformation("MongoChangeStreamWorker finalizado");
    }

    private static CdcEvent CreateCdcEvent(
        ChangeStreamDocument<BsonDocument> change,
        DateTime detectedTime,
        string databaseName,
        string collectionName)
    {
        // Extrai o timestamp do cluster (T0 - momento do write no MongoDB)
        var clusterTime = change.ClusterTime?.Timestamp ?? 0;
        var t0 = DateTimeOffset.FromUnixTimeSeconds(clusterTime).UtcDateTime;

        // Se não conseguir extrair o clusterTime, usa o momento da detecção
        if (t0 == DateTime.MinValue || t0.Year < 2020)
        {
            t0 = detectedTime.AddMilliseconds(-10); // Assume 10ms de latência
        }

        var documentId = change.DocumentKey?["_id"]?.ToString() ?? Guid.NewGuid().ToString();

        string? fullDocument = null;
        if (change.FullDocument != null)
        {
            var jsonSettings = new JsonWriterSettings { OutputMode = JsonOutputMode.CanonicalExtendedJson };
            fullDocument = change.FullDocument.ToJson(jsonSettings);
        }

        return new CdcEvent
        {
            EventId = Guid.NewGuid().ToString(),
            DocumentId = documentId,
            OperationType = change.OperationType.ToString(),
            CollectionName = collectionName,
            DatabaseName = databaseName,
            FullDocument = fullDocument,
            T0_MongoWriteTime = t0,
            T1_ChangeStreamDetectedTime = detectedTime,
            T2_KafkaPublishedTime = DateTime.UtcNow, // Será atualizado após publicação
            ResumeToken = change.ResumeToken?.ToJson()
        };
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("MongoChangeStreamWorker parando...");
        _kafkaProducer.Flush(cancellationToken);
        await base.StopAsync(cancellationToken);
    }
}
