using Processing.Worker;
using Processing.Worker.Services;

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.AddConsole();
builder.Services.AddSingleton<FileProcessorService>();
builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
