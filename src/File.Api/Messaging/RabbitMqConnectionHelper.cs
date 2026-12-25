using RabbitMQ.Client;

namespace File.Api.Messaging;

/// <summary>
/// Tạo <see cref="ConnectionFactory"/> dùng chung cho Producer và Event Subscriber từ <see cref="IConfiguration"/>.
/// </summary>
internal static class RabbitMqConnectionHelper
{
    internal static ConnectionFactory BuildFactory(IConfiguration configuration)
    {
        var hostName = configuration["RabbitMq:HostName"];
        if (string.IsNullOrWhiteSpace(hostName))
            throw new InvalidOperationException("Thiếu cấu hình RabbitMq:HostName.");

        var port = configuration.GetValue<int?>("RabbitMq:Port")
            ?? throw new InvalidOperationException("Thiếu cấu hình RabbitMq:Port.");

        var userName = configuration["RabbitMq:UserName"]
            ?? throw new InvalidOperationException("Thiếu cấu hình RabbitMq:UserName.");

        var password = configuration["RabbitMq:Password"]
            ?? throw new InvalidOperationException("Thiếu cấu hình RabbitMq:Password.");

        return new ConnectionFactory
        {
            HostName                 = hostName,
            Port                     = port,
            UserName                 = userName,
            Password                 = password,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval  = TimeSpan.FromSeconds(10),
        };
    }
}
