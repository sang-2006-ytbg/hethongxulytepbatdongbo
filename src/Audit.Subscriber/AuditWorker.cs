using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts.Constants;
using Shared.Contracts.Messaging;

namespace Audit.Subscriber;

/// <summary>
/// Tùy chọn mẫu định tuyến (routing pattern) cho <see cref="AuditWorker"/>.
/// Cho phép truyền từ tham số dòng lệnh (ví dụ: <c>job.*</c>, <c>job.completed</c>, <c>#</c>) hoặc cấu hình.
/// </summary>
public sealed record AuditSubscriptionOptions(string BindingPattern);

/// <summary>
/// Dịch vụ đăng ký sự kiện độc lập (Pub/Sub Subscriber) minh họa kiến trúc hướng sự kiện (Buổi 7).
/// Sở hữu hàng đợi riêng gắn vào Topic Exchange <c>file.events</c>, nhận bản sao sự kiện song song với
/// <c>File.Api</c> mà không làm thay đổi mã nguồn của Publisher hoặc API.
/// </summary>
public sealed class AuditWorker(
    IConfiguration           configuration,
    AuditSubscriptionOptions options,
    ILogger<AuditWorker>     logger)
    : BackgroundService
{
    private readonly ConcurrentDictionary<string, byte> _processedEventIds = new();
    private IConnection? _connection;
    private IChannel?    _channel;

    private int  _processingEvents;
    private int  _completedEvents;
    private int  _failedEvents;
    private long _totalResultBytes;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var exchangeName   = configuration["RabbitMq:EventsExchange"] ?? EventBusNames.Exchange;
        var bindingPattern = options.BindingPattern;
        var queueName      = BuildQueueName(bindingPattern);
        var factory        = BuildConnectionFactory();

        await ConnectAndBindWithRetryAsync(factory, exchangeName, queueName, bindingPattern, stoppingToken);
        if (_channel is null || stoppingToken.IsCancellationRequested)
            return;

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            await HandleEventAsync(eventArgs, stoppingToken);
        };

        await _channel.BasicConsumeAsync(
            queue:             queueName,
            autoAck:           false,
            consumer:          consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "Audit.Subscriber đang lắng nghe Topic Exchange '{Exchange}' (pattern='{Pattern}', queue='{Queue}'). Nhấn Ctrl+C để dừng.",
            exchangeName, bindingPattern, queueName);

        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("Audit.Subscriber đang dừng theo yêu cầu.");
        }
    }

    private async Task ConnectAndBindWithRetryAsync(
        ConnectionFactory factory,
        string            exchangeName,
        string            queueName,
        string            bindingPattern,
        CancellationToken ct)
    {
        var attempt = 0;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                attempt++;
                _connection = await factory.CreateConnectionAsync(ct);
                _channel    = await _connection.CreateChannelAsync(cancellationToken: ct);

                await _channel.ExchangeDeclareAsync(
                    exchange:          exchangeName,
                    type:              ExchangeType.Topic,
                    durable:           true,
                    autoDelete:        false,
                    arguments:         null,
                    cancellationToken: ct);

                // Hàng đợi riêng biệt cho mỗi Audit.Subscriber đang kết nối
                await _channel.QueueDeclareAsync(
                    queue:             queueName,
                    durable:           false,
                    exclusive:         true,
                    autoDelete:        true,
                    arguments:         null,
                    cancellationToken: ct);

                await _channel.QueueBindAsync(
                    queue:             queueName,
                    exchange:          exchangeName,
                    routingKey:        bindingPattern,
                    arguments:         null,
                    cancellationToken: ct);

                logger.LogInformation(
                    "[Audit] Đã kết nối tới RabbitMQ {Host}:{Port} và đăng ký pattern '{Pattern}'.",
                    factory.HostName, factory.Port, bindingPattern);
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                if (_channel is not null)
                {
                    await _channel.DisposeAsync();
                    _channel = null;
                }
                if (_connection is not null)
                {
                    await _connection.DisposeAsync();
                    _connection = null;
                }

                var delaySeconds = Math.Min(15, Math.Pow(2, Math.Min(attempt, 4)));
                logger.LogWarning(
                    "[Audit] Chưa kết nối được RabbitMQ {Host}:{Port} (lần {Attempt}): {Error}. Thử lại sau {Delay}s...",
                    factory.HostName, factory.Port, attempt, ex.Message, delaySeconds);

                await Task.Delay(TimeSpan.FromSeconds(delaySeconds), ct);
            }
        }
    }

    private async Task HandleEventAsync(BasicDeliverEventArgs eventArgs, CancellationToken stoppingToken)
    {
        if (_channel is null) return;

        JobStatusChangedEvent? evt;
        try
        {
            var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
            evt      = JsonSerializer.Deserialize<JobStatusChangedEvent>(json);
        }
        catch (JsonException ex)
        {
            logger.LogWarning(ex, "[Audit] Bỏ qua sự kiện JSON không hợp lệ (Tag={Tag}).", eventArgs.DeliveryTag);
            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
            return;
        }

        if (evt is null)
        {
            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
            return;
        }

        // 7.2.5: Kiểm tra trùng lặp bằng EventId
        if (!_processedEventIds.TryAdd(evt.EventId, 0))
        {
            logger.LogWarning("[Audit] Bỏ qua sự kiện trùng lặp EventId={EventId}.", evt.EventId);
            await _channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
            return;
        }

        switch (evt.Status)
        {
            case JobStatuses.Processing:
                Interlocked.Increment(ref _processingEvents);
                break;
            case JobStatuses.Completed:
                Interlocked.Increment(ref _completedEvents);
                if (evt.ResultSizeBytes is > 0)
                    Interlocked.Add(ref _totalResultBytes, evt.ResultSizeBytes.Value);
                break;
            case JobStatuses.Failed:
                Interlocked.Increment(ref _failedEvents);
                break;
        }

        logger.LogInformation(
            "[Audit] {EventType} v{Version} | Job={JobId} ({JobType}) | Status={Status} | Result={Result} ({Size} B) | CorrId={CorrId} | Lũy kế: Processing={P}, Completed={C}, Failed={F}, TotalBytes={Bytes}",
            evt.EventType,
            evt.Version,
            evt.JobId,
            evt.JobType,
            evt.Status,
            evt.ResultFileName ?? "-",
            evt.ResultSizeBytes ?? 0,
            evt.CorrelationId,
            Volatile.Read(ref _processingEvents),
            Volatile.Read(ref _completedEvents),
            Volatile.Read(ref _failedEvents),
            Volatile.Read(ref _totalResultBytes));

        await _channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
    }

    private ConnectionFactory BuildConnectionFactory()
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

    private static string BuildQueueName(string bindingPattern)
    {
        var sanitized = bindingPattern
            .Replace("*", "star")
            .Replace("#", "hash");
        return $"{EventBusNames.AuditPrefix}.{sanitized}.{Guid.NewGuid().ToString("N")[..6]}";
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);

        if (_channel is not null)
            await _channel.DisposeAsync();

        if (_connection is not null)
            await _connection.DisposeAsync();
    }
}
