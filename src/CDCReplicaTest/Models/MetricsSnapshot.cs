namespace CDCReplicaTest.Models;

/// <summary>
/// Snapshot completo das métricas do sistema CDC
/// </summary>
public class MetricsSnapshot
{
    public MetricsSummary Summary { get; set; } = new();
    public MetricsPercentiles Percentiles { get; set; } = new();
    public OperationCounts OperationCounts { get; set; } = new();
    public List<RecentEventMetric> RecentEvents { get; set; } = new();
}

/// <summary>
/// Resumo das métricas
/// </summary>
public class MetricsSummary
{
    public long TotalEventsProcessed { get; set; }
    public double AvgEndToEndLatencyMs { get; set; }
    public double AvgChangeStreamLatencyMs { get; set; }
    public double AvgKafkaPublishLatencyMs { get; set; }
    public double AvgKafkaConsumeLatencyMs { get; set; }
    public double AvgRavenWriteLatencyMs { get; set; }
    public double EventsPerSecond { get; set; }
    public double UptimeSeconds { get; set; }
}

/// <summary>
/// Percentis de latência
/// </summary>
public class MetricsPercentiles
{
    public double P50EndToEndMs { get; set; }
    public double P95EndToEndMs { get; set; }
    public double P99EndToEndMs { get; set; }
}

/// <summary>
/// Contagem de operações por tipo
/// </summary>
public class OperationCounts
{
    public long Inserts { get; set; }
    public long Updates { get; set; }
    public long Deletes { get; set; }
    public long Replaces { get; set; }
}

/// <summary>
/// Métrica de evento recente
/// </summary>
public class RecentEventMetric
{
    public string EventId { get; set; } = null!;
    public string OperationType { get; set; } = null!;
    public double EndToEndLatencyMs { get; set; }
    public DateTime Timestamp { get; set; }
}
