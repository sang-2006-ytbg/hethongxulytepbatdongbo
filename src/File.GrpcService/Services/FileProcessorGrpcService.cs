using System.IO.Compression;
using System.Text;
using AsyncFileProcessor.Grpc;
using Grpc.Core;
using Shared.Contracts.Constants;

namespace File.GrpcService.Services;

/// <summary>
/// Thực thi hợp đồng gRPC <see cref="FileProcessor.FileProcessorBase"/> (Buổi 5).
/// Đảm nhận giao tiếp nội bộ service-to-service để xử lý tệp theo yêu cầu từ File.Api.
/// </summary>
public sealed class FileProcessorGrpcService(
    IConfiguration                  config,
    ILogger<FileProcessorGrpcService> logger)
    : FileProcessor.FileProcessorBase
{
    public override Task<PingReply> Ping(PingRequest request, ServerCallContext context)
    {
        logger.LogInformation("[gRPC Ping] Nhận yêu cầu kiểm tra từ: {Caller}",
            string.IsNullOrWhiteSpace(request.Caller) ? "unknown" : request.Caller);

        return Task.FromResult(new PingReply
        {
            ServiceName = "File.GrpcService",
            Status      = "running"
        });
    }

    public override async Task<ProcessFileReply> ProcessFile(
        ProcessFileRequest request,
        ServerCallContext  context)
    {
        // Kiểm tra tính hợp lệ của tham số theo hợp đồng — ném RpcException nếu sai
        if (string.IsNullOrWhiteSpace(request.JobId) || string.IsNullOrWhiteSpace(request.StoredFileName))
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                "JobId và StoredFileName không được để trống."));

        if (!JobTypes.IsValid(request.JobType))
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                $"Loại xử lý '{request.JobType}' không hợp lệ. Chỉ hỗ trợ: {string.Join(", ", JobTypes.All)}."));

        var storageRoot = config["Storage:RootPath"] ?? "/app/storage";
        var sourcePath  = Path.Combine(storageRoot, "uploads", request.StoredFileName);
        if (!System.IO.File.Exists(sourcePath))
            throw new RpcException(new Status(
                StatusCode.NotFound,
                $"Không tìm thấy tệp gốc tại: {request.StoredFileName}"));

        // Mô phỏng thời gian xử lý ngắn (tôn trọng Deadline & CancellationToken từ File.Api)
        var delayMs = config.GetValue("Processing:SimulatedDelayMs", 800);
        if (delayMs > 0)
            await Task.Delay(delayMs, context.CancellationToken);

        var resultsDir = Path.Combine(storageRoot, "results");
        Directory.CreateDirectory(resultsDir);

        var (resultFileName, resultPath, resultContentType) = await ExecuteProcessingAsync(
            request, sourcePath, resultsDir, context.CancellationToken);

        var resultSize = new FileInfo(resultPath).Length;

        logger.LogInformation(
            "[gRPC ProcessFile] Hoàn tất Job {JobId} ({JobType}) | CorrelationId: {CorrId} | Output: {FileName} ({Size} bytes)",
            request.JobId, request.JobType, request.CorrelationId, resultFileName, resultSize);

        return new ProcessFileReply
        {
            JobId             = request.JobId,
            ResultFileName    = resultFileName,
            ResultPath        = resultPath,
            ResultContentType = resultContentType,
            ResultSizeBytes   = resultSize,
            ProcessorName     = "File.GrpcService"
        };
    }

    // ─── Thực thi xử lý tệp mức dịch vụ nội bộ ────────────────────────────────

    private static async Task<(string FileName, string Path, string ContentType)> ExecuteProcessingAsync(
        ProcessFileRequest request,
        string             sourcePath,
        string             resultsDir,
        CancellationToken  ct)
    {
        var baseName    = Path.GetFileNameWithoutExtension(request.OriginalFileName);
        var normalized  = request.JobType.Trim();

        if (string.Equals(normalized, JobTypes.Compress, StringComparison.OrdinalIgnoreCase))
        {
            var zipName = $"{baseName}.zip";
            var zipPath = Path.Combine(resultsDir, $"{request.JobId}_{zipName}");
            await CreateZipArchiveAsync(zipPath, sourcePath, request, ct);
            return (zipName, zipPath, "application/zip");
        }

        // Thumbnail / ConvertFormat: đóng gói đầu ra kèm metadata minh họa luồng gRPC nội bộ
        var suffix = string.Equals(normalized, JobTypes.Thumbnail, StringComparison.OrdinalIgnoreCase)
            ? "_thumb"
            : $"_converted{(string.IsNullOrWhiteSpace(request.TargetFormat) ? "" : $".{request.TargetFormat.Trim().TrimStart('.')}")}";

        var ext        = Path.GetExtension(request.OriginalFileName);
        var outName    = string.Equals(normalized, JobTypes.ConvertFormat, StringComparison.OrdinalIgnoreCase)
                         && !string.IsNullOrWhiteSpace(request.TargetFormat)
            ? $"{baseName}.{request.TargetFormat.Trim().TrimStart('.')}"
            : $"{baseName}{suffix}{(string.IsNullOrEmpty(ext) ? ".txt" : ext)}";

        var outPath = Path.Combine(resultsDir, $"{request.JobId}_{outName}");
        var bytes   = await System.IO.File.ReadAllBytesAsync(sourcePath, ct);
        await System.IO.File.WriteAllBytesAsync(outPath, bytes, ct);

        return (outName, outPath, string.IsNullOrWhiteSpace(request.ContentType) ? "application/octet-stream" : request.ContentType);
    }

    private static async Task CreateZipArchiveAsync(
        string             zipPath,
        string             sourcePath,
        ProcessFileRequest request,
        CancellationToken  ct)
    {
        // Ghi vào file mới sạch sẽ (tránh dư dữ liệu nếu chạy lại cùng JobId)
        if (System.IO.File.Exists(zipPath))
            System.IO.File.Delete(zipPath);

        using var fs      = System.IO.File.Create(zipPath);
        using var archive = new ZipArchive(fs, ZipArchiveMode.Create);

        archive.CreateEntryFromFile(sourcePath, request.OriginalFileName, CompressionLevel.Optimal);

        var manifestEntry = archive.CreateEntry("manifest.txt");
        await using var writer = new StreamWriter(manifestEntry.Open(), Encoding.UTF8);
        await writer.WriteLineAsync($"JobId: {request.JobId}");
        await writer.WriteLineAsync($"FileId: {request.FileId}");
        await writer.WriteLineAsync($"OriginalFileName: {request.OriginalFileName}");
        await writer.WriteLineAsync($"JobType: {request.JobType}");
        await writer.WriteLineAsync($"CorrelationId: {request.CorrelationId}");
        await writer.WriteLineAsync($"ProcessedBy: File.GrpcService");
        await writer.WriteLineAsync($"ProcessedAtUtc: {DateTimeOffset.UtcNow:O}");
        await writer.WriteLineAsync("Sinh vien: Nguyen Trung Sang");
    }
}
