using File.Api.Data;
using File.Api.Data.Entities;
using HotChocolate;
using Shared.Contracts.Constants;

namespace File.Api.GraphQL.Types;

/// <summary>
/// Biểu diễn đối tượng Job trong lược đồ GraphQL (Buổi 4).
/// Tách biệt với <see cref="JobEntity"/> để không lộ đường dẫn tệp nội bộ.
/// </summary>
[GraphQLName("Job")]
public sealed record JobGql(
    Guid            Id,
    Guid            FileId,
    string          JobType,
    string?         TargetFormat,
    string          Status,
    string?         ResultFileName,
    long?           ResultSizeBytes,
    string?         ErrorMessage,
    string          CorrelationId,
    DateTimeOffset  CreatedAt,
    DateTimeOffset? StartedAt,
    DateTimeOffset? CompletedAt,
    string?         DownloadUrl)
{
    /// <summary>Chuyển đổi từ thực thể lưu trữ sang kiểu GraphQL an toàn.</summary>
    internal static JobGql FromEntity(JobEntity entity) => new(
        Id:              entity.Id,
        FileId:          entity.FileId,
        JobType:         entity.JobType,
        TargetFormat:    entity.TargetFormat,
        Status:          entity.Status,
        ResultFileName:  entity.ResultFileName,
        ResultSizeBytes: entity.ResultSizeBytes,
        ErrorMessage:    entity.ErrorMessage,
        CorrelationId:   entity.CorrelationId,
        CreatedAt:       entity.CreatedAt,
        StartedAt:       entity.StartedAt,
        CompletedAt:     entity.CompletedAt,
        DownloadUrl:     entity.Status == JobStatuses.Completed
                             ? $"/files/{entity.FileId}/result?jobId={entity.Id}"
                             : null);

    /// <summary>Bộ phân giải (resolver) lấy thông tin tệp gốc gắn với job này.</summary>
    public FileGql? GetFile([Service] IAppStore store)
    {
        var file = store.GetFile(FileId);
        return file is null ? null : FileGql.FromEntity(file);
    }
}
