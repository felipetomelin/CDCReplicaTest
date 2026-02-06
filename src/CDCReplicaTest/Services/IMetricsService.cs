using CDCReplicaTest.Models;

namespace CDCReplicaTest.Services;

/// <summary>
/// Interface para o serviço de métricas CDC
/// </summary>
public interface IMetricsService
{
    /// <summary>
    /// Registra um evento CDC com todas as métricas de tempo
    /// </summary>
    void RecordEvent(CdcEventWithMetrics eventMetrics);

    /// <summary>
    /// Obtém o snapshot atual das métricas
    /// </summary>
    MetricsSnapshot GetSnapshot();

    /// <summary>
    /// Reseta todas as métricas
    /// </summary>
    void Reset();
}
