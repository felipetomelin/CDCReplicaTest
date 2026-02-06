using CDCReplicaTest.Models;
using CDCReplicaTest.Services;
using Microsoft.AspNetCore.Mvc;

namespace CDCReplicaTest.Controllers;

/// <summary>
/// Controller para operações CRUD de produtos
/// </summary>
[ApiController]
[Route("api/[controller]")]
[Produces("application/json")]
public class ProductsController : ControllerBase
{
    private readonly IMongoService _mongoService;
    private readonly ILogger<ProductsController> _logger;

    public ProductsController(IMongoService mongoService, ILogger<ProductsController> logger)
    {
        _mongoService = mongoService;
        _logger = logger;
    }

    /// <summary>
    /// Lista todos os produtos
    /// </summary>
    [HttpGet]
    [ProducesResponseType(typeof(List<ProductResponseDto>), StatusCodes.Status200OK)]
    public async Task<ActionResult<List<ProductResponseDto>>> GetAll()
    {
        var products = await _mongoService.GetAllAsync();
        var response = products.Select(ProductResponseDto.FromProduct).ToList();
        
        return Ok(response);
    }

    /// <summary>
    /// Busca um produto por ID
    /// </summary>
    [HttpGet("{id}")]
    [ProducesResponseType(typeof(ProductResponseDto), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<ActionResult<ProductResponseDto>> GetById(string id)
    {
        var product = await _mongoService.GetByIdAsync(id);
        
        if (product == null)
        {
            return NotFound(new { message = $"Produto com ID '{id}' não encontrado" });
        }

        return Ok(ProductResponseDto.FromProduct(product));
    }

    /// <summary>
    /// Cria um novo produto
    /// </summary>
    [HttpPost]
    [ProducesResponseType(typeof(ProductResponseDto), StatusCodes.Status201Created)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<ActionResult<ProductResponseDto>> Create([FromBody] CreateProductDto dto)
    {
        if (string.IsNullOrWhiteSpace(dto.Name))
        {
            return BadRequest(new { message = "Nome do produto é obrigatório" });
        }

        if (dto.Price < 0)
        {
            return BadRequest(new { message = "Preço não pode ser negativo" });
        }

        if (dto.Quantity < 0)
        {
            return BadRequest(new { message = "Quantidade não pode ser negativa" });
        }

        var product = await _mongoService.CreateAsync(dto);
        var response = ProductResponseDto.FromProduct(product);

        _logger.LogInformation("Produto criado via API - ID: {Id}", product.Id);

        return CreatedAtAction(nameof(GetById), new { id = product.Id }, response);
    }

    /// <summary>
    /// Atualiza um produto existente
    /// </summary>
    [HttpPut("{id}")]
    [ProducesResponseType(typeof(ProductResponseDto), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<ActionResult<ProductResponseDto>> Update(string id, [FromBody] UpdateProductDto dto)
    {
        if (dto.Price.HasValue && dto.Price < 0)
        {
            return BadRequest(new { message = "Preço não pode ser negativo" });
        }

        if (dto.Quantity.HasValue && dto.Quantity < 0)
        {
            return BadRequest(new { message = "Quantidade não pode ser negativa" });
        }

        var product = await _mongoService.UpdateAsync(id, dto);
        
        if (product == null)
        {
            return NotFound(new { message = $"Produto com ID '{id}' não encontrado" });
        }

        _logger.LogInformation("Produto atualizado via API - ID: {Id}", id);

        return Ok(ProductResponseDto.FromProduct(product));
    }

    /// <summary>
    /// Remove um produto
    /// </summary>
    [HttpDelete("{id}")]
    [ProducesResponseType(StatusCodes.Status204NoContent)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> Delete(string id)
    {
        var deleted = await _mongoService.DeleteAsync(id);
        
        if (!deleted)
        {
            return NotFound(new { message = $"Produto com ID '{id}' não encontrado" });
        }

        _logger.LogInformation("Produto removido via API - ID: {Id}", id);

        return NoContent();
    }
}
