using System.Collections.Concurrent;
using CDCReplicaTest.Models;

namespace CDCReplicaTest.Services;

/// <summary>
/// Serviço singleton para coleta e exposição de métricas CDC
/// Thread-safe para acesso concorrente
/// </summary>
public class MetricsService : IMetricsService
{
    private readonly ConcurrentQueue<CdcEventWithMetrics> _recentEvents = new();
    private readonly object _lock = new();
    
    private readonly DateTime _startTime = DateTime.UtcNow;
    private const int MaxRecentEvents = 1000;

    // Contadores atômicos
    private long _totalEventsProcessed;
    private long _insertCount;
    private long _updateCount;
    private long _deleteCount;
    private long _replaceCount;

    // Somas para cálculo de médias
    private double _sumEndToEndLatency;
    private double _sumChangeStreamLatency;
    private double _sumKafkaPublishLatency;
    private double _sumKafkaConsumeLatency;
    private double _sumRavenWriteLatency;

    // Lista para cálculo de percentis
    private readonly List<double> _endToEndLatencies = new();

    public void RecordEvent(CdcEventWithMetrics eventMetrics)
    {
        lock (_lock)
        {
            _totalEventsProcessed++;

            // Atualiza contadores por tipo de operação
            switch (eventMetrics.OperationType.ToLowerInvariant())
            {
                case "insert":
                    _insertCount++;
                    break;
                case "update":
                    _updateCount++;
                    break;
                case "delete":
                    _deleteCount++;
                    break;
                case "replace":
                    _replaceCount++;
                    break;
            }

            // Acumula latências para cálculo de médias
            _sumEndToEndLatency += eventMetrics.EndToEndLatencyMs;
            _sumChangeStreamLatency += eventMetrics.ChangeStreamLatencyMs;
            _sumKafkaPublishLatency += eventMetrics.KafkaPublishLatencyMs;
            _sumKafkaConsumeLatency += eventMetrics.KafkaConsumeLatencyMs;
            _sumRavenWriteLatency += eventMetrics.RavenWriteLatencyMs;

            // Armazena latência E2E para cálculo de percentis
            _endToEndLatencies.Add(eventMetrics.EndToEndLatencyMs);

            // Adiciona ao histórico recente
            _recentEvents.Enqueue(eventMetrics);

            // Mantém apenas os últimos N eventos
            while (_recentEvents.Count > MaxRecentEvents)
            {
                _recentEvents.TryDequeue(out _);
            }
        }
    }

    public MetricsSnapshot GetSnapshot()
    {
        lock (_lock)
        {
            var uptimeSeconds = (DateTime.UtcNow - _startTime).TotalSeconds;
            var eventsPerSecond = uptimeSeconds > 0 ? _totalEventsProcessed / uptimeSeconds : 0;

            return new MetricsSnapshot
            {
                Summary = new MetricsSummary
                {
                    TotalEventsProcessed = _totalEventsProcessed,
                    AvgEndToEndLatencyMs = _totalEventsProcessed > 0 ? _sumEndToEndLatency / _totalEventsProcessed : 0,
                    AvgChangeStreamLatencyMs = _totalEventsProcessed > 0 ? _sumChangeStreamLatency / _totalEventsProcessed : 0,
                    AvgKafkaPublishLatencyMs = _totalEventsProcessed > 0 ? _sumKafkaPublishLatency / _totalEventsProcessed : 0,
                    AvgKafkaConsumeLatencyMs = _totalEventsProcessed > 0 ? _sumKafkaConsumeLatency / _totalEventsProcessed : 0,
                    AvgRavenWriteLatencyMs = _totalEventsProcessed > 0 ? _sumRavenWriteLatency / _totalEventsProcessed : 0,
                    EventsPerSecond = Math.Round(eventsPerSecond, 2),
                    UptimeSeconds = Math.Round(uptimeSeconds, 2)
                },
                Percentiles = CalculatePercentiles(),
                OperationCounts = new OperationCounts
                {
                    Inserts = _insertCount,
                    Updates = _updateCount,
                    Deletes = _deleteCount,
                    Replaces = _replaceCount
                },
                RecentEvents = GetRecentEventMetrics()
            };
        }
    }

    public void Reset()
    {
        lock (_lock)
        {
            _totalEventsProcessed = 0;
            _insertCount = 0;
            _updateCount = 0;
            _deleteCount = 0;
            _replaceCount = 0;
            _sumEndToEndLatency = 0;
            _sumChangeStreamLatency = 0;
            _sumKafkaPublishLatency = 0;
            _sumKafkaConsumeLatency = 0;
            _sumRavenWriteLatency = 0;
            _endToEndLatencies.Clear();
            
            while (_recentEvents.TryDequeue(out _)) { }
        }
    }

    private MetricsPercentiles CalculatePercentiles()
    {
        if (_endToEndLatencies.Count == 0)
        {
            return new MetricsPercentiles();
        }

        var sorted = _endToEndLatencies.OrderBy(x => x).ToList();
        
        return new MetricsPercentiles
        {
            P50EndToEndMs = Math.Round(GetPercentile(sorted, 50), 2),
            P95EndToEndMs = Math.Round(GetPercentile(sorted, 95), 2),
            P99EndToEndMs = Math.Round(GetPercentile(sorted, 99), 2)
        };
    }

    private static double GetPercentile(List<double> sorted, int percentile)
    {
        if (sorted.Count == 0) return 0;
        
        var index = (int)Math.Ceiling(percentile / 100.0 * sorted.Count) - 1;
        index = Math.Max(0, Math.Min(index, sorted.Count - 1));
        
        return sorted[index];
    }

    private List<RecentEventMetric> GetRecentEventMetrics()
    {
        return _recentEvents
            .TakeLast(10)
            .Select(e => new RecentEventMetric
            {
                EventId = e.EventId,
                OperationType = e.OperationType,
                EndToEndLatencyMs = Math.Round(e.EndToEndLatencyMs, 2),
                Timestamp = e.T4_RavenPersistedTime
            })
            .OrderByDescending(e => e.Timestamp)
            .ToList();
    }
}
