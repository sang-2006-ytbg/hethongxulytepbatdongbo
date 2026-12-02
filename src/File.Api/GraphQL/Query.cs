using File.Api.Data;
using File.Api.GraphQL.Types;
using HotChocolate;
using Shared.Contracts.Constants;
using Shared.Contracts.Dtos;

namespace File.Api.GraphQL;

/// <summary>
/// Điểm vào gốc (Query type) của lược đồ GraphQL (Buổi 4).
/// Cho phép máy khách chọn đúng các trường dữ liệu cần thiết và lồng quan hệ
/// giữa File và Job trong một truy vấn duy nhất tới POST /graphql.
/// </summary>
public sealed class Query
{
    /// <summary>Lấy danh sách toàn bộ tệp đã đăng ký, sắp xếp mới nhất trước.</summary>
    public IReadOnlyList<FileGql> GetFiles([Service] IAppStore store) =>
        store.GetAllFiles()
             .OrderByDescending(f => f.UploadedAt)
             .Select(FileGql.FromEntity)
             .ToList();

    /// <summary>Tra cứu chi tiết một tệp theo mã định danh.</summary>
    public FileGql? GetFile(Guid id, [Service] IAppStore store)
    {
        var file = store.GetFile(id);
        return file is null ? null : FileGql.FromEntity(file);
    }

    /// <summary>Lấy danh sách job xử lý, hỗ trợ lọc tùy chọn theo status và fileId.</summary>
    public IReadOnlyList<JobGql> GetJobs(
        string?            status,
        Guid?              fileId,
        [Service] IAppStore store)
    {
        var jobs = fileId.HasValue
            ? store.GetJobsByFileId(fileId.Value)
            : store.GetAllJobs();

        if (!string.IsNullOrWhiteSpace(status))
        {
            var normalizedStatus = status.Trim();
            jobs = jobs
                .Where(j => string.Equals(j.Status, normalizedStatus, StringComparison.OrdinalIgnoreCase))
                .ToList();
        }

        return jobs
            .OrderByDescending(j => j.CreatedAt)
            .Select(JobGql.FromEntity)
            .ToList();
    }

    /// <summary>Tra cứu chi tiết một job theo mã định danh.</summary>
    public JobGql? GetJob(Guid id, [Service] IAppStore store)
    {
        var job = store.GetJob(id);
        return job is null ? null : JobGql.FromEntity(job);
    }

    /// <summary>Tổng hợp nhanh số lượng tệp và số lượng job theo từng trạng thái.</summary>
    public SystemSummaryDto GetSummary([Service] IAppStore store)
    {
        var files = store.GetAllFiles();
        var jobs  = store.GetAllJobs();

        return new SystemSummaryDto(
            TotalFiles:      files.Count,
            TotalJobs:       jobs.Count,
            PendingCount:    jobs.Count(j => j.Status == JobStatuses.Pending),
            ProcessingCount: jobs.Count(j => j.Status == JobStatuses.Processing),
            CompletedCount:  jobs.Count(j => j.Status == JobStatuses.Completed),
            FailedCount:     jobs.Count(j => j.Status == JobStatuses.Failed));
    }
}
