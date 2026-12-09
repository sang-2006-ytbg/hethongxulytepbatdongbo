using AsyncFileProcessor.Grpc;
using File.Api.Data;
using File.Api.Data.Entities;
using File.Api.Hubs;
using Grpc.Core;
using Microsoft.AspNetCore.SignalR;
using Shared.Contracts.Constants;
using Shared.Contracts.Dtos;
using Shared.Contracts.Messaging;

namespace File.Api.Endpoints;

public static class JobEndpoints
{
    public static IEndpointRouteBuilder MapJobEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/jobs").WithTags("Jobs");

        // POST /jobs — Tạo job xử lý tệp và chuyển sang dịch vụ gRPC nội bộ
        group.MapPost("/", CreateJob)
             .WithSummary("Tạo job xử lý tệp");

        // GET /jobs — Danh sách jobs (hỗ trợ lọc ?status=&fileId=)
        group.MapGet("/", GetAllJobs)
             .WithSummary("Lấy danh sách jobs, hỗ trợ lọc theo status và fileId");

        // GET /jobs/{id} — Trạng thái một job
        group.MapGet("/{id:guid}", GetJobById)
             .WithSummary("Tra cứu chi tiết và trạng thái một job");

        return app;
    }

    // ─── Handlers ────────────────────────────────────────────────────────────

    static IResult CreateJob(
        CreateJobRequest                  request,
        IAppStore                         store,
        FileProcessor.FileProcessorClient grpcClient,
        IHubContext<JobStatusHub>         hubContext,
        IConfiguration                    config,
        ILogger<Program>                  logger)
    {
        // Kiểm tra tệp tồn tại
        var file = store.GetFile(request.FileId);
        if (file is null)
            return Results.NotFound(new ApiError(
                "FILE_NOT_FOUND", "Không tìm thấy tệp cần xử lý."));

        // Kiểm tra loại job hợp lệ
        if (!JobTypes.IsValid(request.JobType))
            return Results.BadRequest(new ApiError(
                "INVALID_JOB_TYPE",
                $"Loại xử lý không hợp lệ. Chỉ hỗ trợ: {string.Join(", ", JobTypes.All)}."));

        var correlationId = Guid.NewGuid().ToString();

        var job = store.AddJob(new JobEntity
        {
            FileId        = request.FileId,
            JobType       = request.JobType.Trim(),
            TargetFormat  = request.TargetFormat?.Trim(),
            Status        = JobStatuses.Pending,
            CorrelationId = correlationId,
        });

        logger.LogInformation(
            "[Job] Đã tạo: {JobId} | File: {FileId} | Loại: {Type} | CorrelationId: {CorrId}",
            job.Id, job.FileId, job.JobType, job.CorrelationId);

        // 5.3.2: Gọi dịch vụ xử lý nội bộ qua gRPC ở nền và đẩy cập nhật qua SignalR
        var deadlineSeconds = config.GetValue("Grpc:DeadlineSeconds", 30);
        _ = ProcessViaGrpcAsync(job, file, deadlineSeconds, store, grpcClient, hubContext, logger);

        return Results.Created($"/jobs/{job.Id}", ToDto(job, file.OriginalFileName));
    }

    static IResult GetAllJobs(
        string?   status,
        Guid?     fileId,
        IAppStore store)
    {
        var jobs = fileId.HasValue
            ? store.GetJobsByFileId(fileId.Value)
            : store.GetAllJobs();

        if (!string.IsNullOrWhiteSpace(status))
            jobs = jobs.Where(j => string.Equals(j.Status, status, StringComparison.OrdinalIgnoreCase))
                       .ToList();

        var result = jobs
            .OrderByDescending(j => j.CreatedAt)
            .Select(j =>
            {
                var file = store.GetFile(j.FileId);
                return ToDto(j, file?.OriginalFileName ?? string.Empty);
            })
            .ToList();

        return Results.Ok(result);
    }

    static IResult GetJobById(Guid id, IAppStore store)
    {
        var job = store.GetJob(id);
        if (job is null)
            return Results.NotFound(new ApiError(
                "JOB_NOT_FOUND", $"Không tìm thấy job với id = {id}."));

        var file = store.GetFile(job.FileId);
        return Results.Ok(ToDto(job, file?.OriginalFileName ?? string.Empty));
    }

    // ─── Gọi dịch vụ gRPC nội bộ & đẩy SignalR (Buổi 5) ───────────────────────

    static async Task ProcessViaGrpcAsync(
        JobEntity                         job,
        FileEntity                        file,
        int                               deadlineSeconds,
        IAppStore                         store,
        FileProcessor.FileProcessorClient grpcClient,
        IHubContext<JobStatusHub>         hubContext,
        ILogger                           logger)
    {
        try
        {
            // Chờ ngắn để máy khách kịp đăng ký WatchJob trên SignalR
            await Task.Delay(TimeSpan.FromMilliseconds(400));

            store.MarkProcessing(job.Id);
            await PublishStatusAsync(job.Id, JobStatuses.Processing, hubContext, logger);

            var grpcRequest = new ProcessFileRequest
            {
                JobId            = job.Id.ToString(),
                FileId           = file.Id.ToString(),
                OriginalFileName = file.OriginalFileName,
                StoredFileName   = file.StoredFileName,
                ContentType      = file.ContentType,
                JobType          = job.JobType,
                TargetFormat     = job.TargetFormat ?? string.Empty,
                CorrelationId    = job.CorrelationId,
            };

            logger.LogInformation(
                "[gRPC Client] Gửi yêu cầu xử lý Job {JobId} sang File.GrpcService (Deadline: {Deadline}s)...",
                job.Id, deadlineSeconds);

            var reply = await grpcClient.ProcessFileAsync(
                grpcRequest,
                deadline: DateTime.UtcNow.AddSeconds(deadlineSeconds));

            store.CompleteJob(
                job.Id,
                reply.ResultFileName,
                reply.ResultPath,
                reply.ResultContentType,
                reply.ResultSizeBytes);

            await PublishStatusAsync(job.Id, JobStatuses.Completed, hubContext, logger);

            logger.LogInformation(
                "[gRPC Client] Hoàn tất Job {JobId} bởi {Processor} → {FileName} ({Size} bytes)",
                job.Id, reply.ProcessorName, reply.ResultFileName, reply.ResultSizeBytes);
        }
        catch (RpcException ex)
        {
            var errorMsg = $"gRPC [{ex.StatusCode}]: {ex.Status.Detail}";
            logger.LogError(ex, "[gRPC Client] Lỗi xử lý Job {JobId}: {Error}", job.Id, errorMsg);

            store.FailJob(job.Id, errorMsg);
            await PublishStatusAsync(job.Id, JobStatuses.Failed, hubContext, logger);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "[Job] Lỗi không mong muốn khi xử lý Job {JobId}", job.Id);

            store.FailJob(job.Id, ex.Message);
            await PublishStatusAsync(job.Id, JobStatuses.Failed, hubContext, logger);
        }
    }

    static async Task PublishStatusAsync(
        Guid                      jobId,
        string                    status,
        IHubContext<JobStatusHub> hubContext,
        ILogger                   logger)
    {
        var message = new JobStatusMessage(jobId, status, DateTimeOffset.UtcNow);

        await hubContext.Clients
            .Group(JobGroups.ForJob(jobId))
            .SendAsync("JobStatusChanged", message);

        logger.LogInformation(
            "[SignalR] Đã đẩy trạng thái: {JobId} → {Status}", jobId, status);
    }

    // ─── Mapper ──────────────────────────────────────────────────────────────

    static JobDto ToDto(JobEntity j, string originalFileName) => new(
        Id:               j.Id,
        FileId:           j.FileId,
        OriginalFileName: originalFileName,
        JobType:          j.JobType,
        Status:           j.Status,
        ResultFileName:   j.ResultFileName,
        ResultSizeBytes:  j.ResultSizeBytes,
        ErrorMessage:     j.ErrorMessage,
        CreatedAt:        j.CreatedAt,
        StartedAt:        j.StartedAt,
        CompletedAt:      j.CompletedAt,
        DownloadUrl:      j.Status == JobStatuses.Completed
                              ? $"/files/{j.FileId}/result?jobId={j.Id}"
                              : null
    );
}
