using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using File.Api.Data;
using File.Api.Hubs;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts.Constants;
using Shared.Contracts.Messaging;

namespace File.Api.Messaging;

/// <summary>
/// Dịch vụ lắng nghe sự kiện <see cref="JobStatusChangedEvent"/> từ Topic Exchange <c>file.events</c> (Buổi 7).
/// Khép kín vòng phản hồi: Worker phát sự kiện → Event Bus → <c>JobEventsSubscriber</c> cập nhật kho trạng thái
/// và đẩy thông báo thời gian thực tới client thông qua SignalR Hub.
/// </summary>
public sealed class JobEventsSubscriber(
    IConfiguration               configuration,
    IAppStore                    store,
    IHubContext<JobStatusHub>    hubContext,
    ILogger<JobEventsSubscriber> logger)
    : BackgroundService
{
    private readonly ConcurrentDictionary<string, byte> _processedEventIds = new();
    private IConnection? _connection;
    private IChannel?    _channel;

    public string ExchangeName =>
        configuration["RabbitMq:EventsExchange"] ?? EventBusNames.Exchange;

    public string EventsQueueName =>
        configuration["RabbitMq:ApiEventsQueue"] ?? EventBusNames.ApiEventsQueue;

    public string BindingPattern =>
        configuration["RabbitMq:EventsBindingPattern"] ?? RoutingKeys.AllJobEventsPattern;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = RabbitMqConnectionHelper.BuildFactory(configuration);

        await ConnectAndBindWithRetryAsync(factory, stoppingToken);
        if (_channel is null || stoppingToken.IsCancellationRequested)
            return;

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
        {
            await HandleEventAsync(eventArgs, stoppingToken);
        };

        await _channel.BasicConsumeAsync(
            queue:             EventsQueueName,
            autoAck:           false,
            consumer:          consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation(
            "[EventBus Subscriber] Đang lắng nghe '{Queue}' (exchange='{Exchange}', pattern='{Pattern}')",
            EventsQueueName, ExchangeName, BindingPattern);

        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("[EventBus Subscriber] Đang dừng theo yêu cầu.");
        }
    }

    private async Task ConnectAndBindWithRetryAsync(ConnectionFactory factory, CancellationToken ct)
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
                    exchange:          ExchangeName,
                    type:              ExchangeType.Topic,
                    durable:           true,
                    autoDelete:        false,
                    arguments:         null,
                    cancellationToken: ct);

                // Mỗi subscriber sở hữu hàng đợi bền vững riêng, bind theo mẫu định tuyến
                await _channel.QueueDeclareAsync(
                    queue:             EventsQueueName,
                    durable:           true,
                    exclusive:         false,
                    autoDelete:        false,
                    arguments:         null,
                    cancellationToken: ct);

                await _channel.QueueBindAsync(
                    queue:             EventsQueueName,
                    exchange:          ExchangeName,
                    routingKey:        BindingPattern,
                    arguments:         null,
                    cancellationToken: ct);

                logger.LogInformation(
                    "[EventBus Subscriber] Đã kết nối tới RabbitMQ {Host}:{Port} và bind '{Queue}' → '{Exchange}' ({Pattern}).",
                    factory.HostName, factory.Port, EventsQueueName, ExchangeName, BindingPattern);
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
                    "[EventBus Subscriber] Chưa kết nối được RabbitMQ {Host}:{Port} (lần {Attempt}): {Error}. Thử lại sau {Delay}s...",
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
            logger.LogWarning(ex,
                "[EventBus Subscriber] Sự kiện JSON không hợp lệ (DeliveryTag={Tag}) → Nack (requeue=false).",
                eventArgs.DeliveryTag);
            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
            return;
        }

        if (evt is null)
        {
            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: false);
            return;
        }

        // 7.2.5: Khử trùng lặp (idempotency) dựa trên EventId
        if (!_processedEventIds.TryAdd(evt.EventId, 0))
        {
            logger.LogDebug(
                "[EventBus Subscriber] Bỏ qua sự kiện trùng lặp EventId={EventId} cho Job={JobId}.",
                evt.EventId, evt.JobId);
            await _channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
            return;
        }

        try
        {
            ApplyEventToStore(evt);

            // 7.2.6: Cầu nối Event Bus → SignalR đẩy trạng thái thời gian thực tới client đang WatchJob
            var signalrMsg = new JobStatusMessage(
                JobId:           evt.JobId,
                Status:          evt.Status,
                UpdatedAt:       evt.OccurredAt,
                ResultFileName:  evt.ResultFileName,
                ResultSizeBytes: evt.ResultSizeBytes,
                ErrorMessage:    evt.ErrorMessage);

            await hubContext.Clients
                .Group(JobGroups.ForJob(evt.JobId))
                .SendAsync("JobStatusChanged", signalrMsg, stoppingToken);

            logger.LogInformation(
                "[EventBus → SignalR] Đã cập nhật & đẩy thông báo: Job {JobId} → {Status} (Event={EventType}, CorrId={CorrId})",
                evt.JobId, evt.Status, evt.EventType, evt.CorrelationId);

            await _channel.BasicAckAsync(eventArgs.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            _processedEventIds.TryRemove(evt.EventId, out _);
        }
        catch (Exception ex)
        {
            _processedEventIds.TryRemove(evt.EventId, out _);
            logger.LogError(ex,
                "[EventBus Subscriber] Lỗi xử lý sự kiện {EventId} cho Job {JobId} → Nack (requeue=true).",
                evt.EventId, evt.JobId);
            await _channel.BasicNackAsync(eventArgs.DeliveryTag, multiple: false, requeue: true);
        }
    }

    private void ApplyEventToStore(JobStatusChangedEvent evt)
    {
        switch (evt.Status)
        {
            case JobStatuses.Processing:
                store.MarkProcessing(evt.JobId);
                break;

            case JobStatuses.Completed:
                store.CompleteJob(
                    evt.JobId,
                    evt.ResultFileName    ?? string.Empty,
                    evt.ResultPath        ?? string.Empty,
                    evt.ResultContentType ?? "application/octet-stream",
                    evt.ResultSizeBytes   ?? 0);
                break;

            case JobStatuses.Failed:
                store.FailJob(evt.JobId, evt.ErrorMessage ?? "Xử lý tệp thất bại.");
                break;
        }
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
