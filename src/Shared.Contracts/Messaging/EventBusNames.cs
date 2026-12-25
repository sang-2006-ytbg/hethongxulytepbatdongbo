namespace Shared.Contracts.Messaging;

/// <summary>
/// Quy ước tên Topic Exchange, Routing Key và hàng đợi subscriber cho kiến trúc hướng sự kiện (Buổi 7).
/// </summary>
public static class EventBusNames
{
    public const string Exchange       = "file.events";
    public const string ApiEventsQueue = "file.api.job-events";
    public const string AuditPrefix    = "file.audit";
}

/// <summary>
/// Routing key phân cấp theo mẫu <c>job.&lt;trạng thái&gt;</c> dùng trên Topic Exchange.
/// </summary>
public static class RoutingKeys
{
    public const string JobProcessing       = "job.processing";
    public const string JobCompleted        = "job.completed";
    public const string JobFailed           = "job.failed";
    public const string AllJobEventsPattern = "job.*";
}
