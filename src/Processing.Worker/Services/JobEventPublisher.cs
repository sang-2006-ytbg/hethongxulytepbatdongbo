using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using Shared.Contracts.Constants;
using Shared.Contracts.Messaging;

namespace Processing.Worker.Services;

/// <summary>
/// Phát sự kiện <see cref="JobStatusChangedEvent"/> lên RabbitMQ Topic Exchange <c>file.events</c> (Buổi 7).
/// Worker không gọi trực tiếp File.Api hay bất kỳ dịch vụ thông báo nào — mọi subscriber tự đăng ký theo chủ đề.
/// </summary>
public sealed class JobEventPublisher(
    IConfiguration             configuration,
    ILogger<JobEventPublisher> logger)
{
    private const string EventVersion = "1.0";

    public string ExchangeName =>
        configuration["RabbitMq:EventsExchange"] ?? EventBusNames.Exchange;

    /// <summary>Khai báo Topic Exchange bền vững (idempotent).</summary>
    public async Task EnsureExchangeAsync(IChannel channel, CancellationToken ct)
    {
        await channel.ExchangeDeclareAsync(
            exchange:          ExchangeName,
            type:              ExchangeType.Topic,
            durable:           true,
            autoDelete:        false,
            arguments:         null,
            cancellationToken: ct);
    }

    public Task PublishProcessingAsync(
        IChannel          channel,
        JobQueuedMessage  job,
        CancellationToken ct)
    {
        var evt = CreateEvent(
            eventType:         RoutingKeys.JobProcessing,
            job:               job,
            status:            JobStatuses.Processing,
            resultFileName:    null,
            resultPath:        null,
            resultContentType: null,
            resultSizeBytes:   null,
            errorMessage:      null);

        return PublishAsync(channel, RoutingKeys.JobProcessing, evt, ct);
    }

    public Task PublishCompletedAsync(
        IChannel            channel,
        JobQueuedMessage    job,
        ProcessedFileResult result,
        CancellationToken   ct)
    {
        var evt = CreateEvent(
            eventType:         RoutingKeys.JobCompleted,
            job:               job,
            status:            JobStatuses.Completed,
            resultFileName:    result.ResultFileName,
            resultPath:        result.ResultPath,
            resultContentType: result.ResultContentType,
            resultSizeBytes:   result.ResultSizeBytes,
            errorMessage:      null);

        return PublishAsync(channel, RoutingKeys.JobCompleted, evt, ct);
    }

    public Task PublishFailedAsync(
        IChannel          channel,
        JobQueuedMessage  job,
        string            errorMessage,
        CancellationToken ct)
    {
        var evt = CreateEvent(
            eventType:         RoutingKeys.JobFailed,
            job:               job,
            status:            JobStatuses.Failed,
            resultFileName:    null,
            resultPath:        null,
            resultContentType: null,
            resultSizeBytes:   null,
            errorMessage:      errorMessage);

        return PublishAsync(channel, RoutingKeys.JobFailed, evt, ct);
    }

    private async Task PublishAsync(
        IChannel              channel,
        string                routingKey,
        JobStatusChangedEvent evt,
        CancellationToken     ct)
    {
        var json = JsonSerializer.Serialize(evt);
        var body = Encoding.UTF8.GetBytes(json);

        var properties = new BasicProperties
        {
            ContentType   = "application/json",
            MessageId     = evt.EventId,
            CorrelationId = evt.CorrelationId,
            Type          = evt.EventType,
            Persistent    = true,
        };

        await channel.BasicPublishAsync(
            exchange:          ExchangeName,
            routingKey:        routingKey,
            mandatory:         false,
            basicProperties:   properties,
            body:              body,
            cancellationToken: ct);

        logger.LogInformation(
            "[EventBus] Đã phát {EventType} ({EventId}) lên '{Exchange}' | Job: {JobId} | CorrelationId: {CorrId}",
            evt.EventType, evt.EventId, ExchangeName, evt.JobId, evt.CorrelationId);
    }

    private static JobStatusChangedEvent CreateEvent(
        string           eventType,
        JobQueuedMessage job,
        string           status,
        string?          resultFileName,
        string?          resultPath,
        string?          resultContentType,
        long?            resultSizeBytes,
        string?          errorMessage) => new(
            EventId:           Guid.NewGuid().ToString(),
            EventType:         eventType,
            Version:           EventVersion,
            JobId:             job.JobId,
            FileId:            job.FileId,
            JobType:           job.JobType,
            Status:            status,
            ResultFileName:    resultFileName,
            ResultPath:        resultPath,
            ResultContentType: resultContentType,
            ResultSizeBytes:   resultSizeBytes,
            ErrorMessage:      errorMessage,
            CorrelationId:     job.CorrelationId,
            OccurredAt:        DateTimeOffset.UtcNow);
}
