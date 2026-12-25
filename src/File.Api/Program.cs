using AsyncFileProcessor.Grpc;
using File.Api.Data;
using File.Api.Endpoints;
using File.Api.GraphQL;
using File.Api.Hubs;
using File.Api.Messaging;
using Grpc.Core;
using Grpc.Net.Client;

var builder = WebApplication.CreateBuilder(args);

// ─── Dịch vụ ────────────────────────────────────────────────────────────────
builder.Services.AddSingleton<IAppStore, InMemoryAppStore>();
builder.Services.AddEndpointsApiExplorer();
builder.Logging.AddConsole();

// 3.2.1: Đăng ký SignalR vào container DI
builder.Services.AddSignalR();

// 4.2: Đăng ký GraphQL Server với lược đồ Query
builder.Services
    .AddGraphQLServer()
    .AddQueryType<Query>();

// 5.2.4 & 5.3.2: Đăng ký GrpcChannel (HTTP/2) và client stub đọc địa chỉ từ IConfiguration
builder.Services.AddSingleton(sp =>
{
    var config  = sp.GetRequiredService<IConfiguration>();
    var grpcUrl = config["Grpc:FileProcessorUrl"]
        ?? throw new InvalidOperationException("Thiếu cấu hình Grpc:FileProcessorUrl.");
    return GrpcChannel.ForAddress(grpcUrl);
});

builder.Services.AddSingleton(sp =>
    new FileProcessor.FileProcessorClient(sp.GetRequiredService<GrpcChannel>()));

// 6.3.1: Đăng ký Producer đẩy công việc xử lý tệp vào RabbitMQ
builder.Services.AddSingleton<RabbitMqPublisher>();

// 7.3.2: Đăng ký Subscriber lắng nghe sự kiện từ Topic Exchange và đẩy SignalR
builder.Services.AddHostedService<JobEventsSubscriber>();

var app = builder.Build();

// Đọc hoặc gán X-Correlation-Id xuyên suốt mọi request tới File.Api
app.Use(async (context, next) =>
{
    const string headerName = "X-Correlation-Id";
    var correlationId = context.Request.Headers[headerName].FirstOrDefault();
    if (string.IsNullOrWhiteSpace(correlationId))
    {
        correlationId = Guid.NewGuid().ToString();
        context.Request.Headers[headerName] = correlationId;
    }

    context.Response.Headers[headerName] = correlationId;
    await next();
});

// ─── Health check ────────────────────────────────────────────────────────────
app.MapGet("/", (IConfiguration config) => Results.Ok(new
{
    service         = "File.Api",
    status          = "running",
    version         = "buoi-7",
    graphqlEndpoint = "/graphql",
    grpcTarget      = config["Grpc:FileProcessorUrl"],
    rabbitMqQueue   = config["RabbitMq:QueueName"],
    eventsExchange  = config["RabbitMq:EventsExchange"],
    apiEventsQueue  = config["RabbitMq:ApiEventsQueue"]
}));

app.MapGet("/health", async (
    FileProcessor.FileProcessorClient grpcClient,
    RabbitMqPublisher                 rabbitPublisher,
    CancellationToken                 ct) =>
{
    var grpcTask = CheckGrpcHealthAsync(grpcClient, ct);
    var rabbitTask = rabbitPublisher.CheckHealthAsync(ct);

    await Task.WhenAll(grpcTask, rabbitTask);

    var grpcHealth = grpcTask.Result;
    var (rabbitConnected, rabbitError) = rabbitTask.Result;

    return Results.Ok(new
    {
        healthy  = true,
        grpc     = grpcHealth,
        rabbitmq = rabbitConnected
            ? new { connected = true, queue = rabbitPublisher.QueueName, error = (string?)null }
            : new { connected = false, queue = rabbitPublisher.QueueName, error = rabbitError }
    });
});

static async Task<object> CheckGrpcHealthAsync(
    FileProcessor.FileProcessorClient grpcClient,
    CancellationToken                 ct)
{
    try
    {
        var reply = await grpcClient.PingAsync(
            new PingRequest { Caller = "File.Api" },
            deadline: DateTime.UtcNow.AddMilliseconds(1500),
            cancellationToken: ct);

        return new { connected = true, service = reply.ServiceName, status = reply.Status };
    }
    catch (RpcException ex)
    {
        return new { connected = false, statusCode = ex.StatusCode.ToString(), detail = ex.Status.Detail };
    }
}

// ─── Endpoints nghiệp vụ ─────────────────────────────────────────────────────
app.MapFileEndpoints();
app.MapJobEndpoints();

// 3.2.1: Ánh xạ hub SignalR vào tuyến /hubs/job-status
app.MapHub<JobStatusHub>("/hubs/job-status");

// 4.2.4: Ánh xạ điểm cuối GraphQL duy nhất vào tuyến /graphql
app.MapGraphQL("/graphql");

app.Run();
