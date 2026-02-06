using MongoDB.Bson;

namespace CDCReplicaTest.Models;

/// <summary>
/// Representa um evento CDC capturado do MongoDB Change Stream
/// </summary>
public class CdcEvent
{
    /// <summary>
    /// ID único do evento
    /// </summary>
    public string EventId { get; set; } = Guid.NewGuid().ToString();

    /// <summary>
    /// ID do documento no MongoDB
    /// </summary>
    public string DocumentId { get; set; } = null!;

    /// <summary>
    /// Tipo de operação: Insert, Update, Replace, Delete
    /// </summary>
    public string OperationType { get; set; } = null!;

    /// <summary>
    /// Nome da collection
    /// </summary>
    public string CollectionName { get; set; } = null!;

    /// <summary>
    /// Nome do database
    /// </summary>
    public string DatabaseName { get; set; } = null!;

    /// <summary>
    /// Documento completo (para Insert/Update/Replace)
    /// </summary>
    public string? FullDocument { get; set; }

    /// <summary>
    /// T0: Timestamp do write original no MongoDB (clusterTime)
    /// </summary>
    public DateTime T0_MongoWriteTime { get; set; }

    /// <summary>
    /// T1: Timestamp quando o Change Stream detectou a mudança
    /// </summary>
    public DateTime T1_ChangeStreamDetectedTime { get; set; }

    /// <summary>
    /// T2: Timestamp quando foi publicado no Kafka
    /// </summary>
    public DateTime T2_KafkaPublishedTime { get; set; }

    /// <summary>
    /// Resume token para resiliência
    /// </summary>
    public string? ResumeToken { get; set; }
}

/// <summary>
/// Evento CDC com métricas completas (após consumo do Kafka e persistência no RavenDB)
/// </summary>
public class CdcEventWithMetrics
{
    public string EventId { get; set; } = null!;
    public string DocumentId { get; set; } = null!;
    public string OperationType { get; set; } = null!;

    /// <summary>
    /// T0: Timestamp do write original no MongoDB
    /// </summary>
    public DateTime T0_MongoWriteTime { get; set; }

    /// <summary>
    /// T1: Timestamp quando o Change Stream detectou
    /// </summary>
    public DateTime T1_ChangeStreamDetectedTime { get; set; }

    /// <summary>
    /// T2: Timestamp quando foi publicado no Kafka
    /// </summary>
    public DateTime T2_KafkaPublishedTime { get; set; }

    /// <summary>
    /// T3: Timestamp quando foi consumido do Kafka
    /// </summary>
    public DateTime T3_KafkaConsumedTime { get; set; }

    /// <summary>
    /// T4: Timestamp quando foi persistido no RavenDB
    /// </summary>
    public DateTime T4_RavenPersistedTime { get; set; }

    // Latências calculadas em milissegundos
    public double ChangeStreamLatencyMs => (T1_ChangeStreamDetectedTime - T0_MongoWriteTime).TotalMilliseconds;
    public double KafkaPublishLatencyMs => (T2_KafkaPublishedTime - T1_ChangeStreamDetectedTime).TotalMilliseconds;
    public double KafkaConsumeLatencyMs => (T3_KafkaConsumedTime - T2_KafkaPublishedTime).TotalMilliseconds;
    public double RavenWriteLatencyMs => (T4_RavenPersistedTime - T3_KafkaConsumedTime).TotalMilliseconds;
    public double EndToEndLatencyMs => (T4_RavenPersistedTime - T0_MongoWriteTime).TotalMilliseconds;
}
