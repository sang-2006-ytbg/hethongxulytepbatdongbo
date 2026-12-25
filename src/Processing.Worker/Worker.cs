using System.Text;
using System.Text.Json;
using Processing.Worker.Services;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts.Messaging;

namespace Processing.Worker;

/// <summary>
/// Dịch vụ xử lý nền lắng nghe hàng đợi <c>file_processing_queue</c> trên RabbitMQ (Buổi 6–7).
/// Sau khi xử lý xong tệp thật, phát sự kiện lên Topic Exchange <c>file.events</c> trước khi gọi <c>BasicAckAsync</c>.
/// </summary>
public sealed class Worker(
    IConfiguration       configuration,
    FileProcessorService processor,
    JobEventPublisher    eventPublisher,
    ILogger<Worker>      logger)
    : BackgroundService
{
    private IConnection? _connection;
    private IChannel?    _channel;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var queueName = configuration["RabbitMq:QueueName"] ?? QueueNames.FileProcessing;
        var factory   = BuildConnectionFactory();

        // Chờ kết nối RabbitMQ sẵn sàng (thử lại nếu broker khởi động chậm)
        await ConnectWithRetryAsync(factory, queueName, stoppingToken);
        if (_channel is null || stoppingToken.IsCancellationRequested)
            return;

        // Phân phối công bằng 1 thông điệp mỗi lần cho từng Worker đang rảnh (Competing Consumers)
        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            await HandleMessageAsync(eventArgs, stoppingToken);
        };

        await _channel.BasicConsumeAsync(
            queue:             queueName,
            autoAck:           false,
            consumer:          consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "Processing.Worker đang lắng nghe hàng đợi '{Queue}' và phát sự kiện tới Topic Exchange '{Exchange}'. Nhấn Ctrl+C để dừng.",
            queueName, eventPublisher.ExchangeName);

        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("Processing.Worker đang dừng xử lý theo yêu cầu.");
        }
    }

    private async Task ConnectWithRetryAsync(
        ConnectionFactory factory,
        string            queueName,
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

                await _channel.QueueDeclareAsync(
                    queue:             queueName,
                    durable:           true,
                    exclusive:         false,
                    autoDelete:        false,
                    arguments:         null,
                    cancellationToken: ct);

                await eventPublisher.EnsureExchangeAsync(_channel, ct);

                logger.LogInformation(
                    "[RabbitMQ] Đã kết nối tới broker {Host}:{Port}, khai báo hàng đợi '{Queue}' và exchange '{Exchange}'.",
                    factory.HostName, factory.Port, queueName, eventPublisher.ExchangeName);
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
                    "[RabbitMQ] Chưa kết nối được tới {Host}:{Port} (lần {Attempt}): {Error}. Thử lại sau {Delay}s...",
                    factory.HostName, factory.Port, attempt, ex.Message, delaySeconds);

                await Task.Delay(TimeSpan.FromSeconds(delaySeconds), ct);
            }
        }
    }

    private async Task HandleMessageAsync(
        BasicDeliverEventArgs eventArgs,
        CancellationToken     stoppingToken)
    {
        if (_channel is null) return;

        JobQueuedMessage? message;
        try
        {
            var json = Encoding.UTF8.GetString(eventArgs.Body.Span);
            message  = JsonSerializer.Deserialize<JobQueuedMessage>(json);
        }
        catch (JsonException ex)
        {
            logger.LogWarning(ex,
                "[Worker] Thông điệp JSON không hợp lệ (DeliveryTag={Tag}) → Nack không đưa lại hàng đợi.",
                eventArgs.DeliveryTag);
            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
            return;
        }

        if (message is null)
        {
            logger.LogWarning(
                "[Worker] Thông điệp rỗng (DeliveryTag={Tag}) → Nack không đưa lại hàng đợi.",
                eventArgs.DeliveryTag);
            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
            return;
        }

        logger.LogInformation(
            "[Worker] Bắt đầu xử lý Job {JobId} | File: {FileId} | Loại: {JobType} | CorrelationId: {CorrId}",
            message.JobId, message.FileId, message.JobType, message.CorrelationId);

        try
        {
            // Chờ ngắn để client kịp đăng ký WatchJob trước khi sự kiện Processing được đẩy qua SignalR
            var preDelayMs = configuration.GetValue("Worker:PreProcessingDelayMs", 400);
            if (preDelayMs > 0)
                await Task.Delay(preDelayMs, stoppingToken);

            await eventPublisher.PublishProcessingAsync(_channel, message, stoppingToken);

            var delayMs = configuration.GetValue("Worker:SimulatedDelayMs", 1500);
            if (delayMs > 0)
                await Task.Delay(delayMs, stoppingToken);

            var result = await processor.ProcessAsync(message, stoppingToken);

            logger.LogInformation(
                "[Worker] Hoàn tất Job {JobId} | Kết quả: {FileName} ({Size} bytes) | Lưu tại: {Path} | CorrelationId: {CorrId}",
                message.JobId, result.ResultFileName, result.ResultSizeBytes, result.ResultPath, message.CorrelationId);

            // 7.3.1: Phát sự kiện hoàn tất lên Topic Exchange trước khi BasicAckAsync để tránh mất đồng bộ nếu lỗi giữa chừng
            await eventPublisher.PublishCompletedAsync(_channel, message, result, stoppingToken);

            await _channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Worker dừng đột ngột trước khi Ack → RabbitMQ tự giao lại cho worker khác
            logger.LogWarning(
                "[Worker] Đang tắt giữa chừng khi xử lý Job {JobId} — giữ nguyên thông điệp chưa Ack trên hàng đợi.",
                message.JobId);
        }
        catch (Exception ex) when (ex is FileNotFoundException or ArgumentException)
        {
            logger.LogError(ex,
                "[Worker] Lỗi dữ liệu không thể phục hồi cho Job {JobId} | CorrelationId: {CorrId} → phát job.failed & Nack (requeue=false).",
                message.JobId, message.CorrelationId);

            try
            {
                await eventPublisher.PublishFailedAsync(_channel, message, ex.Message, stoppingToken);
            }
            catch (Exception pubEx)
            {
                logger.LogWarning(pubEx,
                    "[Worker] Không thể phát sự kiện job.failed cho Job {JobId}.", message.JobId);
            }

            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex,
                "[Worker] Lỗi tạm thời khi xử lý Job {JobId} | CorrelationId: {CorrId} → Nack (requeue=true).",
                message.JobId, message.CorrelationId);
            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: true);
        }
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

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);

        if (_channel is not null)
            await _channel.DisposeAsync();

        if (_connection is not null)
            await _connection.DisposeAsync();
    }
}
