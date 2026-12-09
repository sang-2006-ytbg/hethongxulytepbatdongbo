using File.Api.Data.Entities;
using Shared.Contracts.Constants;

namespace File.Api.Data;

/// <summary>
/// Lưu trữ dữ liệu in-memory dùng chung cho các endpoint và resolver.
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
        return file;
    }

    public FileEntity? GetFile(Guid id)
    {
        lock (_lock) return _files.FirstOrDefault(f => f.Id == id);
    }

    public IReadOnlyList<FileEntity> GetAllFiles()
    {
        lock (_lock) return [.. _files];
    }

    public JobEntity AddJob(JobEntity job)
    {
        lock (_lock) _jobs.Add(job);
        return job;
    }

    public JobEntity? GetJob(Guid id)
    {
        lock (_lock) return _jobs.FirstOrDefault(j => j.Id == id);
    }

    public IReadOnlyList<JobEntity> GetAllJobs()
    {
        lock (_lock) return [.. _jobs];
    }

    public IReadOnlyList<JobEntity> GetJobsByFileId(Guid fileId)
    {
        lock (_lock) return _jobs.Where(j => j.FileId == fileId).ToList();
    }

    public JobEntity? UpdateJobStatus(Guid id, string status) =>
        UpdateJob(id, job => job.Status = status);

    public JobEntity? MarkProcessing(Guid id) =>
        UpdateJob(id, job =>
        {
            job.Status    = JobStatuses.Processing;
            job.StartedAt = DateTimeOffset.UtcNow;
        });

    public JobEntity? CompleteJob(
        Guid   id,
        string resultFileName,
        string resultPath,
        string resultContentType,
        long   resultSizeBytes) =>
        UpdateJob(id, job =>
        {
            job.Status            = JobStatuses.Completed;
            job.ResultFileName    = resultFileName;
            job.ResultPath        = resultPath;
            job.ResultContentType = resultContentType;
            job.ResultSizeBytes   = resultSizeBytes;
            job.CompletedAt       = DateTimeOffset.UtcNow;
        });

    public JobEntity? FailJob(Guid id, string errorMessage) =>
        UpdateJob(id, job =>
        {
            job.Status       = JobStatuses.Failed;
            job.ErrorMessage = errorMessage;
            job.CompletedAt  = DateTimeOffset.UtcNow;
        });

    private JobEntity? UpdateJob(Guid id, Action<JobEntity> mutate)
    {
        lock (_lock)
        {
            var job = _jobs.FirstOrDefault(j => j.Id == id);
            if (job is null) return null;

            mutate(job);
            return job;
        }
    }
}
