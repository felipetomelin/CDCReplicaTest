using System.Text.Json;
using CDCReplicaTest.Models;
using CDCReplicaTest.Services;
using Confluent.Kafka;
using Raven.Client.Documents;

namespace CDCReplicaTest.Workers;

/// <summary>
/// Worker que consome eventos do Kafka e persiste no RavenDB
/// </summary>
public class KafkaToRavenWorker : BackgroundService
{
    private readonly IConsumer<string, string> _kafkaConsumer;
    private readonly IDocumentStore _documentStore;
    private readonly IMetricsService _metricsService;
    private readonly IConfiguration _configuration;
    private readonly ILogger<KafkaToRavenWorker> _logger;

    public KafkaToRavenWorker(
        IConsumer<string, string> kafkaConsumer,
        IDocumentStore documentStore,
        IMetricsService metricsService,
        IConfiguration configuration,
        ILogger<KafkaToRavenWorker> logger)
    {
        _kafkaConsumer = kafkaConsumer;
        _documentStore = documentStore;
        _metricsService = metricsService;
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("KafkaToRavenWorker iniciando...");

        // Delay curto; o Kafka consumer precisa estar subscrito antes de chegar mensagens
        await Task.Delay(3000, stoppingToken);

        var kafkaTopic = _configuration["Kafka:Topic"] ?? "cdc-events";

        // Assign à partição 0 evita dependência do group coordinator (host→Docker)
        _kafkaConsumer.Assign(new[] { new TopicPartitionOffset(new TopicPartition(kafkaTopic, 0), Offset.Beginning) });
        _logger.LogInformation("KafkaToRavenWorker: Consumer atribuído à partição 0 do tópico {Topic}. BootstrapServers: {Bootstrap}. RavenDB: {RavenUrl}, Database: {Db}",
            kafkaTopic,
            _configuration["Kafka:BootstrapServers"] ?? "localhost:9094",
            string.Join(",", _configuration.GetSection("RavenDB:Urls").Get<string[]>() ?? Array.Empty<string>()),
            _configuration["RavenDB:Database"] ?? "CDCTest");

        var nullConsumeCount = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            ConsumeResult<string, string>? consumeResult = null;
            try
            {
                consumeResult = _kafkaConsumer.Consume(TimeSpan.FromMilliseconds(50));

                if (consumeResult == null)
                {
                    nullConsumeCount++;
                    if (nullConsumeCount % 60 == 1)
                    {
                        _logger.LogDebug("Consume retornou null (iteração {Count}), aguardando mensagens.", nullConsumeCount);
                    }
                    continue;
                }

                var t3 = DateTime.UtcNow; // T3: Momento do consumo

                _logger.LogInformation(
                    "Mensagem recebida do Kafka - Key: {Key}, Partition: {Partition}, Offset: {Offset}",
                    consumeResult.Message.Key,
                    consumeResult.Partition.Value,
                    consumeResult.Offset.Value);

                // Deserializa o evento CDC
                var cdcEvent = JsonSerializer.Deserialize<CdcEvent>(
                    consumeResult.Message.Value,
                    new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

                if (cdcEvent == null)
                {
                    _logger.LogWarning("Evento CDC inválido recebido. Payload (primeiros 500 chars): {Payload}",
                        consumeResult.Message.Value?.Length > 500 ? consumeResult.Message.Value[..500] + "..." : consumeResult.Message.Value);
                    _kafkaConsumer.Commit(consumeResult);
                    continue;
                }

                // Processa o evento no RavenDB
                await ProcessEventAsync(cdcEvent, t3, stoppingToken);

                // Commit do offset após sucesso
                _kafkaConsumer.Commit(consumeResult);
            }
            catch (ConsumeException ex)
            {
                _logger.LogError(ex, "Erro ao consumir mensagem do Kafka");
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                if (consumeResult != null)
                {
                    try
                    {
                        _kafkaConsumer.Commit(consumeResult);
                        _logger.LogWarning("Mensagem com falha de processamento ignorada (offset avançado para não travar). Offset: {Offset}. Erro: {Error}", consumeResult.Offset.Value, ex.Message);
                    }
                    catch (Exception commitEx)
                    {
                        // Coordinator inacessível (ex.: host→Docker com listener PLAINTEXT) — avança com Seek para não travar
                        var nextOffset = new TopicPartitionOffset(consumeResult.TopicPartition, consumeResult.Offset.Value + 1);
                        try
                        {
                            _kafkaConsumer.Seek(nextOffset);
                            _logger.LogWarning("Commit falhou (coordinator). Offset avançado via Seek para {Offset}. Erro commit: {Error}", nextOffset.Offset.Value, commitEx.Message);
                        }
                        catch (Exception seekEx)
                        {
                            _logger.LogError(seekEx, "Erro ao fazer Seek após falha de commit. Offset: {Offset}.", consumeResult.Offset.Value);
                        }
                    }
                }
                else
                {
                    _logger.LogError(ex, "Erro no KafkaToRavenWorker. Verifique Kafka (127.0.0.1:9094) e RavenDB (http://127.0.0.1:8080). Detalhes: {Message}", ex.Message);
                }
                await Task.Delay(100, stoppingToken);
            }
        }

        _logger.LogInformation("KafkaToRavenWorker finalizado");
    }

    private async Task ProcessEventAsync(CdcEvent cdcEvent, DateTime t3, CancellationToken stoppingToken)
    {
        using var session = _documentStore.OpenAsyncSession();

        var operationType = cdcEvent.OperationType.ToLowerInvariant();
        var ravenDocId = $"products/{cdcEvent.DocumentId}";

        try
        {
            if (operationType == "delete")
            {
                // Remove o documento do RavenDB
                session.Delete(ravenDocId);
                _logger.LogInformation("Documento marcado para remoção - RavenId: {RavenId}", ravenDocId);
            }
            else if (!string.IsNullOrEmpty(cdcEvent.FullDocument))
            {
                // Mapeia o documento para RavenProduct
                var ravenProduct = MapToRavenProduct(cdcEvent);
                ravenProduct.Id = ravenDocId;

                await session.StoreAsync(ravenProduct, ravenDocId, stoppingToken);
                _logger.LogInformation(
                    "Documento armazenado - RavenId: {RavenId}, Operation: {Operation}",
                    ravenDocId, cdcEvent.OperationType);
            }

            await session.SaveChangesAsync(stoppingToken);

            // T4: Momento da persistência
            var t4 = DateTime.UtcNow;

            // Registra métricas
            var eventWithMetrics = new CdcEventWithMetrics
            {
                EventId = cdcEvent.EventId,
                DocumentId = cdcEvent.DocumentId,
                OperationType = cdcEvent.OperationType,
                T0_MongoWriteTime = cdcEvent.T0_MongoWriteTime,
                T1_ChangeStreamDetectedTime = cdcEvent.T1_ChangeStreamDetectedTime,
                T2_KafkaPublishedTime = cdcEvent.T2_KafkaPublishedTime,
                T3_KafkaConsumedTime = t3,
                T4_RavenPersistedTime = t4
            };

            _metricsService.RecordEvent(eventWithMetrics);

            _logger.LogInformation(
                "Evento processado - EventId: {EventId}, E2E Latency: {Latency}ms",
                cdcEvent.EventId,
                Math.Round(eventWithMetrics.EndToEndLatencyMs, 2));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Erro ao processar evento no RavenDB - EventId: {EventId}", cdcEvent.EventId);
            throw;
        }
    }

    private static RavenProduct MapToRavenProduct(CdcEvent cdcEvent)
    {
        // Parse do documento JSON do MongoDB
        using var doc = JsonDocument.Parse(cdcEvent.FullDocument!);
        var root = doc.RootElement;

        return new RavenProduct
        {
            MongoId = cdcEvent.DocumentId,
            Name = GetStringProperty(root, "name") ?? "Unknown",
            Price = GetDecimalProperty(root, "price"),
            Quantity = GetIntProperty(root, "quantity"),
            CreatedAt = GetDateTimeProperty(root, "createdAt"),
            UpdatedAt = GetNullableDateTimeProperty(root, "updatedAt"),
            ReplicatedAt = DateTime.UtcNow
        };
    }

    private static string? GetStringProperty(JsonElement element, string propertyName)
    {
        if (element.TryGetProperty(propertyName, out var prop))
        {
            return prop.GetString();
        }
        return null;
    }

    private static decimal GetDecimalProperty(JsonElement element, string propertyName)
    {
        if (element.TryGetProperty(propertyName, out var prop))
        {
            // MongoDB armazena decimal como objeto $numberDecimal
            if (prop.ValueKind == JsonValueKind.Object && prop.TryGetProperty("$numberDecimal", out var decimalProp))
            {
                if (decimal.TryParse(decimalProp.GetString(), out var decimalValue))
                {
                    return decimalValue;
                }
            }
            else if (prop.ValueKind == JsonValueKind.Number)
            {
                return prop.GetDecimal();
            }
        }
        return 0;
    }

    private static int GetIntProperty(JsonElement element, string propertyName)
    {
        if (element.TryGetProperty(propertyName, out var prop))
        {
            if (prop.ValueKind == JsonValueKind.Number)
            {
                return prop.GetInt32();
            }
        }
        return 0;
    }

    private static DateTime GetDateTimeProperty(JsonElement element, string propertyName)
    {
        if (element.TryGetProperty(propertyName, out var prop))
        {
            // MongoDB Extended JSON: $date pode ser string, number ou objeto com $numberLong
            if (prop.ValueKind == JsonValueKind.Object && prop.TryGetProperty("$date", out var dateProp))
            {
                if (dateProp.ValueKind == JsonValueKind.String)
                {
                    if (DateTime.TryParse(dateProp.GetString(), out var dateValue))
                        return dateValue;
                }
                else if (dateProp.ValueKind == JsonValueKind.Number)
                {
                    return DateTimeOffset.FromUnixTimeMilliseconds(dateProp.GetInt64()).UtcDateTime;
                }
                else if (dateProp.ValueKind == JsonValueKind.Object && dateProp.TryGetProperty("$numberLong", out var longProp))
                {
                    var longStr = longProp.GetString();
                    if (long.TryParse(longStr, out var ms))
                        return DateTimeOffset.FromUnixTimeMilliseconds(ms).UtcDateTime;
                }
            }
            else if (prop.ValueKind == JsonValueKind.String)
            {
                if (DateTime.TryParse(prop.GetString(), out var dateValue))
                    return dateValue;
            }
            else if (prop.ValueKind == JsonValueKind.Number)
            {
                return DateTimeOffset.FromUnixTimeMilliseconds(prop.GetInt64()).UtcDateTime;
            }
        }
        return DateTime.UtcNow;
    }

    private static DateTime? GetNullableDateTimeProperty(JsonElement element, string propertyName)
    {
        if (element.TryGetProperty(propertyName, out var prop))
        {
            if (prop.ValueKind == JsonValueKind.Null)
            {
                return null;
            }
            return GetDateTimeProperty(element, propertyName);
        }
        return null;
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("KafkaToRavenWorker parando...");
        _kafkaConsumer.Close();
        await base.StopAsync(cancellationToken);
    }
}
