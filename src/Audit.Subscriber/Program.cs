using Audit.Subscriber;
using Shared.Contracts.Messaging;

var builder = Host.CreateApplicationBuilder(args);

var cliPattern = args.FirstOrDefault(a => !a.StartsWith('-') && !a.Contains('='));
var pattern = !string.IsNullOrWhiteSpace(cliPattern)
    ? cliPattern.Trim()
    : builder.Configuration["RabbitMq:BindingPattern"] ?? RoutingKeys.AllJobEventsPattern;

builder.Logging.AddConsole();
builder.Services.AddSingleton(new AuditSubscriptionOptions(pattern));
builder.Services.AddHostedService<AuditWorker>();

var host = builder.Build();
host.Run();
