using CDCReplicaTest.Models;

namespace CDCReplicaTest.Services;

/// <summary>
/// Interface para operações CRUD no MongoDB
/// </summary>
public interface IMongoService
{
    /// <summary>
    /// Obtém todos os produtos
    /// </summary>
    Task<List<Product>> GetAllAsync();

    /// <summary>
    /// Obtém um produto por ID
    /// </summary>
    Task<Product?> GetByIdAsync(string id);

    /// <summary>
    /// Cria um novo produto
    /// </summary>
    Task<Product> CreateAsync(CreateProductDto dto);

    /// <summary>
    /// Atualiza um produto existente
    /// </summary>
    Task<Product?> UpdateAsync(string id, UpdateProductDto dto);

    /// <summary>
    /// Remove um produto
    /// </summary>
    Task<bool> DeleteAsync(string id);
}
