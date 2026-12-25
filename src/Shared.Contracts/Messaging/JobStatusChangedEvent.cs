namespace Shared.Contracts.Messaging;

/// <summary>
/// Sự kiện vòng đời xử lý job được <c>Processing.Worker</c> phát lên Topic Exchange <c>file.events</c> (Buổi 7).
/// Chứa <see cref="EventId"/> duy nhất phục vụ khử trùng lặp (idempotency) ở các subscriber
/// và <see cref="Version"/> để quản lý tương thích cấu trúc sự kiện.
/// </summary>
public sealed record JobStatusChangedEvent(
    string         EventId,
    string         EventType,
    string         Version,
    Guid           JobId,
    Guid           FileId,
    string         JobType,
    string         Status,
    string?        ResultFileName,
    string?        ResultPath,
    string?        ResultContentType,
    long?          ResultSizeBytes,
    string?        ErrorMessage,
    string         CorrelationId,
    DateTimeOffset OccurredAt);
