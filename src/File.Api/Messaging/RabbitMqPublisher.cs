using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using Shared.Contracts.Messaging;

namespace File.Api.Messaging;

/// <summary>
/// Thành phần Producer đẩy công việc xử lý tệp (<see cref="JobQueuedMessage"/>)
/// vào hàng đợi bền vững trên RabbitMQ (Buổi 6).
/// Tái sử dụng một <see cref="IConnection"/> lâu dài, tạo <see cref="IChannel"/> ngắn hạn cho mỗi lần gửi.
/// </summary>
public sealed class RabbitMqPublisher : IAsyncDisposable
{
    private readonly IConfiguration _configuration;
    private readonly ILogger<RabbitMqPublisher> _logger;
    private readonly SemaphoreSlim _connectLock = new(1, 1);
    private readonly string _queueName;
    private IConnection? _connection;

    public RabbitMqPublisher(
        IConfiguration             configuration,
        ILogger<RabbitMqPublisher> logger)
    {
        _configuration = configuration;
        _logger        = logger;
        _queueName     = configuration["RabbitMq:QueueName"] ?? QueueNames.FileProcessing;
    }

    public string QueueName => _queueName;

    /// <summary>
    /// Đẩy thông điệp <see cref="JobQueuedMessage"/> vào hàng đợi bền vững với <c>Persistent = true</c>.
    /// </summary>
    public async Task PublishJobAsync(JobQueuedMessage message, CancellationToken ct = default)
    {
        var connection = await GetOrCreateConnectionAsync(ct);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: ct);

        await channel.QueueDeclareAsync(
            queue:             _queueName,
            durable:           true,
            exclusive:         false,
            autoDelete:        false,
            arguments:         null,
            cancellationToken: ct);

        var json = JsonSerializer.Serialize(message);
        var body = Encoding.UTF8.GetBytes(json);

        var properties = new BasicProperties
        {
            ContentType   = "application/json",
            MessageId     = message.JobId.ToString(),
            CorrelationId = message.CorrelationId,
            Persistent    = true,
        };

        await channel.BasicPublishAsync(
            exchange:          string.Empty,
            routingKey:        _queueName,
            mandatory:         false,
            basicProperties:   properties,
            body:              body,
            cancellationToken: ct);

        _logger.LogInformation(
            "[RabbitMQ Publisher] Đã đưa Job {JobId} ({JobType}) vào hàng đợi '{Queue}' | CorrelationId: {CorrId}",
            message.JobId, message.JobType, _queueName, message.CorrelationId);
    }

    /// <summary>
    /// Kiểm tra nhanh khả năng kết nối tới RabbitMQ cho endpoint <c>/health</c>.
    /// </summary>
    public async Task<(bool Connected, string? Error)> CheckHealthAsync(CancellationToken ct = default)
    {
        try
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(TimeSpan.FromMilliseconds(2500));

            var connection = await GetOrCreateConnectionAsync(timeoutCts.Token);
            return connection.IsOpen
                ? (true, null)
                : (false, "Kết nối RabbitMQ đang ở trạng thái đóng.");
        }
        catch (Exception ex)
        {
            return (false, ex.Message);
        }
    }

    private async Task<IConnection> GetOrCreateConnectionAsync(CancellationToken ct)
    {
        if (_connection is { IsOpen: true })
            return _connection;

        await _connectLock.WaitAsync(ct);
        try
        {
            if (_connection is { IsOpen: true })
                return _connection;

            if (_connection is not null)
                await _connection.DisposeAsync();

            var factory = RabbitMqConnectionHelper.BuildFactory(_configuration);
            _connection = await factory.CreateConnectionAsync(ct);
            return _connection;
        }
        finally
        {
            _connectLock.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
            await _connection.DisposeAsync();

        _connectLock.Dispose();
    }
}
