using File.GrpcService.Services;

var builder = WebApplication.CreateBuilder(args);

// 5.2.3: Đăng ký dịch vụ gRPC vào container DI
builder.Services.AddGrpc();
builder.Logging.AddConsole();

var app = builder.Build();

// 5.2.3: Ánh xạ dịch vụ gRPC xử lý tệp vào tuyến HTTP/2
app.MapGrpcService<FileProcessorGrpcService>();

app.MapGet("/", () => Results.Ok(new
{
    service = "File.GrpcService",
    status  = "running",
    version = "buoi-5"
}));

app.Run();
