using AsyncFileProcessor.Grpc;
using File.Api.Data;
using File.Api.Endpoints;
using File.Api.GraphQL;
using File.Api.Hubs;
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

var app = builder.Build();

// ─── Health check ────────────────────────────────────────────────────────────
app.MapGet("/", (IConfiguration config) => Results.Ok(new
{
    service         = "File.Api",
    status          = "running",
    version         = "buoi-5",
    graphqlEndpoint = "/graphql",
    grpcTarget      = config["Grpc:FileProcessorUrl"]
}));

app.MapGet("/health", async (
    FileProcessor.FileProcessorClient grpcClient,
    CancellationToken                 ct) =>
{
    try
    {
        var reply = await grpcClient.PingAsync(
            new PingRequest { Caller = "File.Api" },
            deadline: DateTime.UtcNow.AddSeconds(2),
            cancellationToken: ct);

        return Results.Ok(new
        {
            healthy = true,
            grpc    = new { connected = true, service = reply.ServiceName, status = reply.Status }
        });
    }
    catch (RpcException ex)
    {
        return Results.Ok(new
        {
            healthy = true,
            grpc    = new { connected = false, statusCode = ex.StatusCode.ToString(), detail = ex.Status.Detail }
        });
    }
});

// ─── Endpoints nghiệp vụ ─────────────────────────────────────────────────────
app.MapFileEndpoints();
app.MapJobEndpoints();

// 3.2.1: Ánh xạ hub SignalR vào tuyến /hubs/job-status
app.MapHub<JobStatusHub>("/hubs/job-status");

// 4.2.4: Ánh xạ điểm cuối GraphQL duy nhất vào tuyến /graphql
app.MapGraphQL("/graphql");

app.Run();
