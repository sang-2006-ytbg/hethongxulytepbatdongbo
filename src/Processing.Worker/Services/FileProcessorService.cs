using System.IO.Compression;
using System.Text;
using Shared.Contracts.Constants;
using Shared.Contracts.Messaging;
using SkiaSharp;

namespace Processing.Worker.Services;

/// <summary>
/// Kết quả sau khi Worker xử lý xong một tệp vật lý.
/// </summary>
public sealed record ProcessedFileResult(
    string ResultFileName,
    string ResultPath,
    string ResultContentType,
    long   ResultSizeBytes);

/// <summary>
/// Thực thi xử lý tệp thật cho 3 thao tác: <c>Compress</c>, <c>Thumbnail</c> và <c>ConvertFormat</c>.
/// Đọc tệp từ thư mục chia sẻ <c>{Storage:RootPath}/uploads</c> và xuất kết quả ra <c>{Storage:RootPath}/results</c>.
/// </summary>
public sealed class FileProcessorService(
    IConfiguration                configuration,
    ILogger<FileProcessorService> logger)
{
    private const int ThumbnailWidthPx = 320;

    public async Task<ProcessedFileResult> ProcessAsync(
        JobQueuedMessage  message,
        CancellationToken ct = default)
    {
        if (!JobTypes.IsValid(message.JobType))
            throw new ArgumentException($"Loại xử lý không hợp lệ: '{message.JobType}'.");

        var storageRoot = configuration["Storage:RootPath"] ?? "/app/storage";
        var uploadsDir  = Path.Combine(storageRoot, "uploads");
        var resultsDir  = Path.Combine(storageRoot, "results");
        Directory.CreateDirectory(resultsDir);

        var sourcePath       = FindUploadedFile(uploadsDir, message.FileId);
        var originalFileName = ExtractOriginalFileName(sourcePath, message.FileId);
        var normalizedType   = message.JobType.Trim();

        if (string.Equals(normalizedType, JobTypes.Compress, StringComparison.OrdinalIgnoreCase))
            return await CompressAsync(message, sourcePath, originalFileName, resultsDir, ct);

        if (string.Equals(normalizedType, JobTypes.Thumbnail, StringComparison.OrdinalIgnoreCase))
            return await CreateThumbnailAsync(message, sourcePath, originalFileName, resultsDir, ct);

        return await ConvertFormatAsync(message, sourcePath, originalFileName, resultsDir, ct);
    }

    private static string FindUploadedFile(string uploadsDir, Guid fileId)
    {
        if (!Directory.Exists(uploadsDir))
            throw new FileNotFoundException($"Thư mục lưu trữ không tồn tại: {uploadsDir}");

        var matches = Directory.GetFiles(uploadsDir, $"{fileId}_*");
        if (matches.Length == 0)
            throw new FileNotFoundException($"Không tìm thấy tệp gốc cho FileId = {fileId} trong '{uploadsDir}'.");

        return matches[0];
    }

    private static string ExtractOriginalFileName(string storedPath, Guid fileId)
    {
        var storedName = Path.GetFileName(storedPath);
        var prefix     = $"{fileId}_";
        return storedName.StartsWith(prefix, StringComparison.OrdinalIgnoreCase)
            ? storedName[prefix.Length..]
            : storedName;
    }

    private async Task<ProcessedFileResult> CompressAsync(
        JobQueuedMessage  message,
        string            sourcePath,
        string            originalFileName,
        string            resultsDir,
        CancellationToken ct)
    {
        var baseName = Path.GetFileNameWithoutExtension(originalFileName);
        var zipName  = $"{baseName}.zip";
        var zipPath  = Path.Combine(resultsDir, $"{message.JobId}_{zipName}");

        await CreateMetadataArchiveAsync(
            zipPath, sourcePath, originalFileName, message, "Nén tệp gốc bằng ZipArchive", ct);

        var size = new FileInfo(zipPath).Length;
        return new ProcessedFileResult(zipName, zipPath, "application/zip", size);
    }

    private async Task<ProcessedFileResult> CreateThumbnailAsync(
        JobQueuedMessage  message,
        string            sourcePath,
        string            originalFileName,
        string            resultsDir,
        CancellationToken ct)
    {
        var baseName = Path.GetFileNameWithoutExtension(originalFileName);

        using var sourceBitmap = SKBitmap.Decode(sourcePath);
        if (sourceBitmap is null)
        {
            // Fallback: Tệp không phải ảnh → đóng gói bản metadata thay vì văng lỗi
            logger.LogWarning(
                "[Processor] Tệp '{File}' không phải ảnh hợp lệ cho Thumbnail, tạo gói metadata fallback. CorrelationId: {CorrId}",
                originalFileName, message.CorrelationId);

            var fallbackName = $"{baseName}_thumb_metadata.zip";
            var fallbackPath = Path.Combine(resultsDir, $"{message.JobId}_{fallbackName}");
            await CreateMetadataArchiveAsync(
                fallbackPath, sourcePath, originalFileName, message,
                "Fallback Thumbnail: tệp nguồn không phải định dạng ảnh.", ct);

            var fallbackSize = new FileInfo(fallbackPath).Length;
            return new ProcessedFileResult(fallbackName, fallbackPath, "application/zip", fallbackSize);
        }

        var targetWidth  = Math.Min(ThumbnailWidthPx, sourceBitmap.Width);
        var targetHeight = Math.Max(1, (int)Math.Round((double)sourceBitmap.Height * targetWidth / sourceBitmap.Width));
        var resizeInfo   = new SKImageInfo(targetWidth, targetHeight);

        using var resized = sourceBitmap.Resize(resizeInfo, new SKSamplingOptions(SKFilterMode.Linear, SKMipmapMode.Linear))
            ?? throw new InvalidOperationException("Không thể thay đổi kích thước ảnh thumbnail.");

        using var encoded = resized.Encode(SKEncodedImageFormat.Png, 90)
            ?? throw new InvalidOperationException("Không thể mã hóa ảnh thumbnail sang PNG.");

        var outName = $"{baseName}_thumb.png";
        var outPath = Path.Combine(resultsDir, $"{message.JobId}_{outName}");

        await using (var outStream = File.Create(outPath))
        {
            encoded.SaveTo(outStream);
        }

        ct.ThrowIfCancellationRequested();

        var size = new FileInfo(outPath).Length;
        return new ProcessedFileResult(outName, outPath, "image/png", size);
    }

    private async Task<ProcessedFileResult> ConvertFormatAsync(
        JobQueuedMessage  message,
        string            sourcePath,
        string            originalFileName,
        string            resultsDir,
        CancellationToken ct)
    {
        var baseName     = Path.GetFileNameWithoutExtension(originalFileName);
        var targetFormat = string.IsNullOrWhiteSpace(message.TargetFormat)
            ? "webp"
            : message.TargetFormat.Trim().TrimStart('.').ToLowerInvariant();

        using var sourceBitmap = SKBitmap.Decode(sourcePath);
        if (sourceBitmap is null)
        {
            // Fallback: Tệp không phải ảnh → chuẩn hóa bản gói metadata thay vì văng lỗi
            logger.LogWarning(
                "[Processor] Tệp '{File}' không phải ảnh hợp lệ cho ConvertFormat, tạo gói metadata fallback. CorrelationId: {CorrId}",
                originalFileName, message.CorrelationId);

            var fallbackName = $"{baseName}_converted_metadata.zip";
            var fallbackPath = Path.Combine(resultsDir, $"{message.JobId}_{fallbackName}");
            await CreateMetadataArchiveAsync(
                fallbackPath, sourcePath, originalFileName, message,
                $"Fallback ConvertFormat ({targetFormat}): tệp nguồn không phải định dạng ảnh.", ct);

            var fallbackSize = new FileInfo(fallbackPath).Length;
            return new ProcessedFileResult(fallbackName, fallbackPath, "application/zip", fallbackSize);
        }

        var (ext, contentType, skFormat) = targetFormat switch
        {
            "jpg" or "jpeg" => ("jpg", "image/jpeg", SKEncodedImageFormat.Jpeg),
            "png"           => ("png", "image/png",  SKEncodedImageFormat.Png),
            _               => ("webp", "image/webp", SKEncodedImageFormat.Webp),
        };

        using var encoded = sourceBitmap.Encode(skFormat, 90)
            ?? throw new InvalidOperationException($"Không thể chuyển đổi ảnh sang định dạng {ext}.");

        var outName = $"{baseName}.{ext}";
        var outPath = Path.Combine(resultsDir, $"{message.JobId}_{outName}");

        await using (var outStream = File.Create(outPath))
        {
            encoded.SaveTo(outStream);
        }

        ct.ThrowIfCancellationRequested();

        var size = new FileInfo(outPath).Length;
        return new ProcessedFileResult(outName, outPath, contentType, size);
    }

    private static async Task CreateMetadataArchiveAsync(
        string            zipPath,
        string            sourcePath,
        string            originalFileName,
        JobQueuedMessage  message,
        string            note,
        CancellationToken ct)
    {
        if (File.Exists(zipPath))
            File.Delete(zipPath);

        using var fs      = File.Create(zipPath);
        using var archive = new ZipArchive(fs, ZipArchiveMode.Create);

        archive.CreateEntryFromFile(sourcePath, originalFileName, CompressionLevel.Optimal);

        var manifestEntry = archive.CreateEntry("manifest.txt");
        await using var writer = new StreamWriter(manifestEntry.Open(), Encoding.UTF8);
        await writer.WriteLineAsync($"JobId: {message.JobId}");
        await writer.WriteLineAsync($"FileId: {message.FileId}");
        await writer.WriteLineAsync($"OriginalFileName: {originalFileName}");
        await writer.WriteLineAsync($"JobType: {message.JobType}");
        await writer.WriteLineAsync($"TargetFormat: {message.TargetFormat ?? "(none)"}");
        await writer.WriteLineAsync($"CorrelationId: {message.CorrelationId}");
        await writer.WriteLineAsync($"Note: {note}");
        await writer.WriteLineAsync("ProcessedBy: Processing.Worker");
        await writer.WriteLineAsync($"ProcessedAtUtc: {DateTimeOffset.UtcNow:O}");
        await writer.WriteLineAsync("Sinh vien: Nguyen Trung Sang");
    }
}
