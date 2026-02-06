using CDCReplicaTest.Services;
using CDCReplicaTest.Workers;
using Confluent.Kafka;
using MongoDB.Driver;
using Raven.Client.Documents;

var builder = WebApplication.CreateBuilder(args);

// ==================== Logging ====================
builder.Logging.ClearProviders();
builder.Logging.AddConsole();
builder.Logging.SetMinimumLevel(LogLevel.Information);

// ==================== MongoDB ====================
builder.Services.AddSingleton<IMongoClient>(sp =>
{
    var connectionString = builder.Configuration["MongoDB:ConnectionString"] 
        ?? "mongodb://localhost:27017/?replicaSet=rs0";
    
    var settings = MongoClientSettings.FromConnectionString(connectionString);
    settings.ServerSelectionTimeout = TimeSpan.FromSeconds(30);
    settings.ConnectTimeout = TimeSpan.FromSeconds(30);
    
    return new MongoClient(settings);
});

// ==================== Kafka Producer ====================
builder.Services.AddSingleton<IProducer<string, string>>(sp =>
{
    var config = new ProducerConfig
    {
        BootstrapServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9094",
        ClientId = "cdc-producer",
        Acks = Acks.All,
        EnableIdempotence = false,
        MessageSendMaxRetries = 3,
        RetryBackoffMs = 1000,
        LingerMs = 0
    };
    
    return new ProducerBuilder<string, string>(config)
        .SetErrorHandler((_, e) => Console.WriteLine($"Kafka Producer Error: {e.Reason}"))
        .Build();
});

// ==================== Kafka Consumer ====================
builder.Services.AddSingleton<IConsumer<string, string>>(sp =>
{
    var config = new ConsumerConfig
    {
        BootstrapServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9094",
        GroupId = builder.Configuration["Kafka:GroupId"] ?? "cdc-consumer-group",
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = false,
        EnablePartitionEof = false,
        FetchMinBytes = 1,
        FetchWaitMaxMs = 50
    };
    
    return new ConsumerBuilder<string, string>(config)
        .SetErrorHandler((_, e) => Console.WriteLine($"Kafka Consumer Error: {e.Reason}"))
        .Build();
});

// ==================== RavenDB ====================
builder.Services.AddSingleton<IDocumentStore>(sp =>
{
    var urls = builder.Configuration.GetSection("RavenDB:Urls").Get<string[]>() 
        ?? new[] { "http://localhost:8080" };
    var database = builder.Configuration["RavenDB:Database"] ?? "CDCTest";
    
    var store = new DocumentStore
    {
        Urls = urls,
        Database = database,
        Conventions =
        {
            MaxNumberOfRequestsPerSession = 100
        }
    };
    
    store.Initialize();
    
    // Garante que o database existe
    try
    {
        store.Maintenance.Server.Send(
            new Raven.Client.ServerWide.Operations.CreateDatabaseOperation(
                new Raven.Client.ServerWide.DatabaseRecord(database)));
    }
    catch (Exception)
    {
        // Database já existe, ignora
    }
    
    return store;
});

// ==================== Services ====================
builder.Services.AddSingleton<IMetricsService, MetricsService>();
builder.Services.AddScoped<IMongoService, MongoService>();

// ==================== Workers ====================
builder.Services.AddHostedService<MongoChangeStreamWorker>();
builder.Services.AddHostedService<KafkaToRavenWorker>();

// ==================== Controllers ====================
builder.Services.AddControllers();

// ==================== Swagger ====================
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(c =>
{
    c.SwaggerDoc("v1", new Microsoft.OpenApi.Models.OpenApiInfo
    {
        Title = "CDC Replica Test API",
        Version = "v1",
        Description = "POC para teste de CDC do MongoDB via Kafka para RavenDB com métricas de performance"
    });
});

var app = builder.Build();

// ==================== Pipeline ====================
app.UseSwagger();
app.UseSwaggerUI(c =>
{
    c.SwaggerEndpoint("/swagger/v1/swagger.json", "CDC Replica Test API v1");
    c.RoutePrefix = "swagger";
});

app.UseHttpsRedirection();
app.UseAuthorization();
app.MapControllers();

// Endpoint de health check
app.MapGet("/health", () => Results.Ok(new { status = "healthy", timestamp = DateTime.UtcNow }));

// Redireciona root para Swagger
app.MapGet("/", () => Results.Redirect("/swagger"));

Console.WriteLine("===========================================");
Console.WriteLine("  CDC Replica Test - POC");
Console.WriteLine("===========================================");
Console.WriteLine($"  Swagger UI: http://localhost:5000/swagger");
Console.WriteLine($"  API Metrics: http://localhost:5000/api/metrics");
Console.WriteLine($"  Health: http://localhost:5000/health");
Console.WriteLine("===========================================");

app.Run();
