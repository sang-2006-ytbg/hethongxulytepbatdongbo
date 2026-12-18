namespace Shared.Contracts.Messaging;

/// <summary>
/// Tên các hàng đợi RabbitMQ dùng chung giữa Producer (File.Api) và Consumer (Processing.Worker).
/// </summary>
public static class QueueNames
{
    public const string FileProcessing = "file_processing_queue";
}
