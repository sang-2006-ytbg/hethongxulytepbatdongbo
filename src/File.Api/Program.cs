using File.Api.Data;
using File.Api.Endpoints;
using File.Api.GraphQL;
using File.Api.Hubs;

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

var app = builder.Build();

// ─── Health check ────────────────────────────────────────────────────────────
app.MapGet("/", () => Results.Ok(new
{
    service         = "File.Api",
    status          = "running",
    version         = "buoi-4",
    graphqlEndpoint = "/graphql"
}));
app.MapGet("/health", () => Results.Ok(new { healthy = true }));

// ─── Endpoints nghiệp vụ ─────────────────────────────────────────────────────
app.MapFileEndpoints();
app.MapJobEndpoints();

// 3.2.1: Ánh xạ hub SignalR vào tuyến /hubs/job-status
app.MapHub<JobStatusHub>("/hubs/job-status");

// 4.2.4: Ánh xạ điểm cuối GraphQL duy nhất vào tuyến /graphql
app.MapGraphQL("/graphql");

app.Run();
