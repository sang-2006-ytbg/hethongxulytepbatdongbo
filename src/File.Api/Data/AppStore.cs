using File.Api.Data.Entities;
using Shared.Contracts.Constants;

namespace File.Api.Data;

/// <summary>
/// Lưu trữ dữ liệu in-memory an toàn đa luồng dùng chung cho các endpoint, GraphQL resolver và subscriber.
/// </summary>
public interface IAppStore
{
    // Files
    FileEntity AddFile(FileEntity file);
    FileEntity? GetFile(Guid id);
    IReadOnlyList<FileEntity> GetAllFiles();

    // Jobs
    JobEntity AddJob(JobEntity job);
    JobEntity? GetJob(Guid id);
    IReadOnlyList<JobEntity> GetAllJobs();
    IReadOnlyList<JobEntity> GetJobsByFileId(Guid fileId);

    JobEntity? UpdateJobStatus(Guid id, string status);
    JobEntity? MarkProcessing(Guid id);
    JobEntity? CompleteJob(Guid id, string resultFileName, string resultPath, string resultContentType, long resultSizeBytes);
    JobEntity? FailJob(Guid id, string errorMessage);
}

public sealed class InMemoryAppStore : IAppStore
{
    private readonly List<FileEntity> _files = [];
    private readonly List<JobEntity>  _jobs  = [];
    private readonly Lock _lock = new();

    public FileEntity AddFile(FileEntity file)
    {
        lock (_lock) _files.Add(file);
        return CloneFile(file);
    }

    public FileEntity? GetFile(Guid id)
    {
        lock (_lock)
        {
            var found = _files.FirstOrDefault(f => f.Id == id);
            return found is null ? null : CloneFile(found);
        }
    }

    public IReadOnlyList<FileEntity> GetAllFiles()
    {
        lock (_lock) return _files.Select(CloneFile).ToList();
    }

    public JobEntity AddJob(JobEntity job)
    {
        lock (_lock) _jobs.Add(job);
        return CloneJob(job);
    }

    public JobEntity? GetJob(Guid id)
    {
        lock (_lock)
        {
            var found = _jobs.FirstOrDefault(j => j.Id == id);
            return found is null ? null : CloneJob(found);
        }
    }

    public IReadOnlyList<JobEntity> GetAllJobs()
    {
        lock (_lock) return _jobs.Select(CloneJob).ToList();
    }

    public IReadOnlyList<JobEntity> GetJobsByFileId(Guid fileId)
    {
        lock (_lock) return _jobs.Where(j => j.FileId == fileId).Select(CloneJob).ToList();
    }

    public JobEntity? UpdateJobStatus(Guid id, string status) =>
        UpdateJob(id, job => job.Status = status);

    public JobEntity? MarkProcessing(Guid id) =>
        UpdateJob(id, job =>
        {
            job.StartedAt = DateTimeOffset.UtcNow;
            job.Status    = JobStatuses.Processing;
        });

    public JobEntity? CompleteJob(
        Guid   id,
        string resultFileName,
        string resultPath,
        string resultContentType,
        long   resultSizeBytes) =>
        UpdateJob(id, job =>
        {
            job.ResultFileName    = resultFileName;
            job.ResultPath        = resultPath;
            job.ResultContentType = resultContentType;
            job.ResultSizeBytes   = resultSizeBytes;
            job.CompletedAt       = DateTimeOffset.UtcNow;
            job.Status            = JobStatuses.Completed;
        });

    public JobEntity? FailJob(Guid id, string errorMessage) =>
        UpdateJob(id, job =>
        {
            job.ErrorMessage = errorMessage;
            job.CompletedAt  = DateTimeOffset.UtcNow;
            job.Status       = JobStatuses.Failed;
        });

    private JobEntity? UpdateJob(Guid id, Action<JobEntity> mutate)
    {
        lock (_lock)
        {
            var job = _jobs.FirstOrDefault(j => j.Id == id);
            if (job is null) return null;

            mutate(job);
            return CloneJob(job);
        }
    }

    private static FileEntity CloneFile(FileEntity f) => new()
    {
        Id               = f.Id,
        OriginalFileName = f.OriginalFileName,
        StoredFileName   = f.StoredFileName,
        StoredPath       = f.StoredPath,
        ContentType      = f.ContentType,
        SizeBytes        = f.SizeBytes,
        UploadedAt       = f.UploadedAt,
    };

    private static JobEntity CloneJob(JobEntity j) => new()
    {
        Id                = j.Id,
        FileId            = j.FileId,
        JobType           = j.JobType,
        TargetFormat      = j.TargetFormat,
        Status            = j.Status,
        ResultFileName    = j.ResultFileName,
        ResultPath        = j.ResultPath,
        ResultContentType = j.ResultContentType,
        ResultSizeBytes   = j.ResultSizeBytes,
        ErrorMessage      = j.ErrorMessage,
        CorrelationId     = j.CorrelationId,
        RetryCount        = j.RetryCount,
        CreatedAt         = j.CreatedAt,
        StartedAt         = j.StartedAt,
        CompletedAt       = j.CompletedAt,
    };
}
