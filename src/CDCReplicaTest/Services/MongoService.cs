using CDCReplicaTest.Models;
using MongoDB.Driver;

namespace CDCReplicaTest.Services;

/// <summary>
/// Serviço para operações CRUD no MongoDB
/// </summary>
public class MongoService : IMongoService
{
    private readonly IMongoCollection<Product> _collection;
    private readonly ILogger<MongoService> _logger;

    public MongoService(IMongoClient mongoClient, IConfiguration configuration, ILogger<MongoService> logger)
    {
        _logger = logger;
        
        var databaseName = configuration["MongoDB:Database"] ?? "cdc_test";
        var collectionName = configuration["MongoDB:Collection"] ?? "products";
        
        var database = mongoClient.GetDatabase(databaseName);
        _collection = database.GetCollection<Product>(collectionName);
        
        _logger.LogInformation("MongoService inicializado - Database: {Database}, Collection: {Collection}", 
            databaseName, collectionName);
    }

    public async Task<List<Product>> GetAllAsync()
    {
        _logger.LogDebug("Buscando todos os produtos");
        return await _collection.Find(_ => true).ToListAsync();
    }

    public async Task<Product?> GetByIdAsync(string id)
    {
        _logger.LogDebug("Buscando produto por ID: {Id}", id);
        return await _collection.Find(p => p.Id == id).FirstOrDefaultAsync();
    }

    public async Task<Product> CreateAsync(CreateProductDto dto)
    {
        var product = new Product
        {
            Name = dto.Name,
            Price = dto.Price,
            Quantity = dto.Quantity,
            CreatedAt = DateTime.UtcNow
        };

        await _collection.InsertOneAsync(product);
        
        _logger.LogInformation("Produto criado - ID: {Id}, Nome: {Name}", product.Id, product.Name);
        
        return product;
    }

    public async Task<Product?> UpdateAsync(string id, UpdateProductDto dto)
    {
        var existingProduct = await GetByIdAsync(id);
        
        if (existingProduct == null)
        {
            _logger.LogWarning("Produto não encontrado para atualização - ID: {Id}", id);
            return null;
        }

        var updateDefinition = Builders<Product>.Update
            .Set(p => p.UpdatedAt, DateTime.UtcNow);

        if (dto.Name != null)
        {
            updateDefinition = updateDefinition.Set(p => p.Name, dto.Name);
        }

        if (dto.Price.HasValue)
        {
            updateDefinition = updateDefinition.Set(p => p.Price, dto.Price.Value);
        }

        if (dto.Quantity.HasValue)
        {
            updateDefinition = updateDefinition.Set(p => p.Quantity, dto.Quantity.Value);
        }

        var options = new FindOneAndUpdateOptions<Product>
        {
            ReturnDocument = ReturnDocument.After
        };

        var filter = Builders<Product>.Filter.Eq(p => p.Id, id);
        
        Product? updatedProduct = await _collection.FindOneAndUpdateAsync(
            filter,
            updateDefinition,
            options,
            CancellationToken.None
        );

        _logger.LogInformation("Produto atualizado - ID: {Id}", id);
        
        return updatedProduct;
    }

    public async Task<bool> DeleteAsync(string id)
    {
        var result = await _collection.DeleteOneAsync(p => p.Id == id);
        
        if (result.DeletedCount > 0)
        {
            _logger.LogInformation("Produto removido - ID: {Id}", id);
            return true;
        }

        _logger.LogWarning("Produto não encontrado para remoção - ID: {Id}", id);
        return false;
    }
}
