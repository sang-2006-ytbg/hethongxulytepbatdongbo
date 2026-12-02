using File.Api.Data;
using File.Api.Data.Entities;
using HotChocolate;
using Shared.Contracts.Constants;

namespace File.Api.GraphQL.Types;

/// <summary>
/// Biểu diễn đối tượng File trong lược đồ GraphQL (Buổi 4).
/// Tách biệt với <see cref="FileEntity"/> để không lộ đường dẫn lưu trữ nội bộ.
/// </summary>
[GraphQLName("File")]
public sealed record FileGql(
    Guid           Id,
    string         OriginalFileName,
    string         ContentType,
    long           SizeBytes,
    DateTimeOffset UploadedAt)
{
    /// <summary>Chuyển đổi từ thực thể lưu trữ sang kiểu GraphQL an toàn.</summary>
    internal static FileGql FromEntity(FileEntity entity) => new(
        Id:               entity.Id,
        OriginalFileName: entity.OriginalFileName,
        ContentType:      entity.ContentType,
        SizeBytes:        entity.SizeBytes,
        UploadedAt:       entity.UploadedAt);

    /// <summary>Bộ phân giải (resolver) lấy danh sách job của tệp, sắp xếp mới nhất trước.</summary>
    public IReadOnlyList<JobGql> GetJobs([Service] IAppStore store) =>
        store.GetJobsByFileId(Id)
             .OrderByDescending(j => j.CreatedAt)
             .Select(JobGql.FromEntity)
             .ToList();

    /// <summary>Bộ phân giải lấy job gần nhất của tệp.</summary>
    public JobGql? GetLatestJob([Service] IAppStore store)
    {
        var latest = store.GetJobsByFileId(Id)
            .OrderByDescending(j => j.CreatedAt)
            .FirstOrDefault();

        return latest is null ? null : JobGql.FromEntity(latest);
    }

    /// <summary>Tổng số job đã tạo cho tệp này.</summary>
    public int GetJobCount([Service] IAppStore store) =>
        store.GetJobsByFileId(Id).Count;

    /// <summary>Cho biết tệp đã có kết quả xử lý hoàn tất hay chưa.</summary>
    public bool GetHasResult([Service] IAppStore store)
    {
        var latest = store.GetJobsByFileId(Id)
            .OrderByDescending(j => j.CreatedAt)
            .FirstOrDefault();

        return latest?.Status == JobStatuses.Completed;
    }
}
