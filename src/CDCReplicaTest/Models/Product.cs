using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;

namespace CDCReplicaTest.Models;

/// <summary>
/// Entidade Product para MongoDB
/// </summary>
public class Product
{
    [BsonId]
    [BsonRepresentation(BsonType.ObjectId)]
    public string Id { get; set; } = null!;

    [BsonElement("name")]
    public string Name { get; set; } = null!;

    [BsonElement("price")]
    [BsonRepresentation(BsonType.Decimal128)]
    public decimal Price { get; set; }

    [BsonElement("quantity")]
    public int Quantity { get; set; }

    [BsonElement("createdAt")]
    public DateTime CreatedAt { get; set; }

    [BsonElement("updatedAt")]
    public DateTime? UpdatedAt { get; set; }
}

/// <summary>
/// Entidade Product para RavenDB
/// </summary>
public class RavenProduct
{
    public string Id { get; set; } = null!;
    public string MongoId { get; set; } = null!;
    public string Name { get; set; } = null!;
    public decimal Price { get; set; }
    public int Quantity { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime? UpdatedAt { get; set; }
    public DateTime ReplicatedAt { get; set; }
}
