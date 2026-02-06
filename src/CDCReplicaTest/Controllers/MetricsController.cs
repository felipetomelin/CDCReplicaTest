using CDCReplicaTest.Models;
using CDCReplicaTest.Services;
using Microsoft.AspNetCore.Mvc;

namespace CDCReplicaTest.Controllers;

/// <summary>
/// Controller para exposição de métricas CDC
/// </summary>
[ApiController]
[Route("api/[controller]")]
[Produces("application/json")]
public class MetricsController : ControllerBase
{
    private readonly IMetricsService _metricsService;
    private readonly ILogger<MetricsController> _logger;

    public MetricsController(IMetricsService metricsService, ILogger<MetricsController> logger)
    {
        _metricsService = metricsService;
        _logger = logger;
    }

    /// <summary>
    /// Obtém o snapshot completo das métricas CDC
    /// </summary>
    /// <remarks>
    /// Retorna:
    /// - Summary: médias de latência, throughput, uptime
    /// - Percentiles: p50, p95, p99 da latência E2E
    /// - OperationCounts: contagem por tipo de operação
    /// - RecentEvents: últimos 10 eventos processados
    /// </remarks>
    [HttpGet]
    [ProducesResponseType(typeof(MetricsSnapshot), StatusCodes.Status200OK)]
    public ActionResult<MetricsSnapshot> GetMetrics()
    {
        var snapshot = _metricsService.GetSnapshot();
        return Ok(snapshot);
    }

    /// <summary>
    /// Obtém apenas o resumo das métricas
    /// </summary>
    [HttpGet("summary")]
    [ProducesResponseType(typeof(MetricsSummary), StatusCodes.Status200OK)]
    public ActionResult<MetricsSummary> GetSummary()
    {
        var snapshot = _metricsService.GetSnapshot();
        return Ok(snapshot.Summary);
    }

    /// <summary>
    /// Obtém os percentis de latência
    /// </summary>
    [HttpGet("percentiles")]
    [ProducesResponseType(typeof(MetricsPercentiles), StatusCodes.Status200OK)]
    public ActionResult<MetricsPercentiles> GetPercentiles()
    {
        var snapshot = _metricsService.GetSnapshot();
        return Ok(snapshot.Percentiles);
    }

    /// <summary>
    /// Obtém a contagem de operações por tipo
    /// </summary>
    [HttpGet("operations")]
    [ProducesResponseType(typeof(OperationCounts), StatusCodes.Status200OK)]
    public ActionResult<OperationCounts> GetOperationCounts()
    {
        var snapshot = _metricsService.GetSnapshot();
        return Ok(snapshot.OperationCounts);
    }

    /// <summary>
    /// Reseta todas as métricas (útil para novos testes)
    /// </summary>
    [HttpPost("reset")]
    [ProducesResponseType(StatusCodes.Status200OK)]
    public IActionResult ResetMetrics()
    {
        _metricsService.Reset();
        _logger.LogInformation("Métricas resetadas via API");
        
        return Ok(new { message = "Métricas resetadas com sucesso" });
    }
}
