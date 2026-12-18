using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR.Client;
using Shared.Contracts.Dtos;

// URL API từ tham số dòng lệnh, mặc định http://localhost:5000
var apiBaseUrl = args.Length > 0 ? args[0].TrimEnd('/') : "http://localhost:5000";

using var http = new HttpClient { BaseAddress = new Uri(apiBaseUrl) };

Console.WriteLine("╔══════════════════════════════════════════════════════════╗");
Console.WriteLine("║        HỆ THỐNG XỬ LÝ TỆP BẤT ĐỒNG BỘ — CLIENT          ║");
Console.WriteLine($"║        API: {apiBaseUrl,-44} ║");
Console.WriteLine("╚══════════════════════════════════════════════════════════╝");
Console.WriteLine();

// ─── 1. Kiểm tra API health (gRPC + RabbitMQ) ───────────────────────────────
Console.WriteLine("▶ [1] Kiểm tra trạng thái API và các kết nối...");
try
{
    var health = await http.GetStringAsync("/health");
    Console.WriteLine($"   ✓ API sẵn sàng: {health.Trim()}");
}
catch
{
    Console.ForegroundColor = ConsoleColor.Red;
    Console.WriteLine($"   ✗ Không kết nối được API tại {apiBaseUrl}. Hãy khởi động File.Api trước.");
    Console.ResetColor();
    return;
}
Console.WriteLine();

// ─── 2. Kiểm tra kênh SignalR Hub (Buổi 3) ──────────────────────────────────
Console.WriteLine("▶ [2] Kiểm tra kết nối SignalR tới /hubs/job-status...");
await using (var connection = new HubConnectionBuilder()
    .WithUrl($"{apiBaseUrl}/hubs/job-status")
    .WithAutomaticReconnect()
    .Build())
{
    await connection.StartAsync();
    Console.WriteLine($"   ✓ SignalR Hub sẵn sàng (ConnectionId: {connection.ConnectionId![..8]}…)");
}
Console.WriteLine();

// ─── 3. Tải tệp lên (POST /files) qua multipart/form-data ───────────────────
Console.WriteLine("▶ [3] Tải tệp văn bản và tệp ảnh mẫu lên hệ thống (POST /files)...");

var textFilePath = Path.Combine(Path.GetTempPath(), "demo_document.txt");
await File.WriteAllTextAsync(textFilePath,
    "FILE NÀY DÙNG ĐỂ DEMO — Hệ thống xử lý tệp bất đồng bộ (Buổi 6: RabbitMQ + Worker)\nSinh viên: Nguyễn Trung Sáng");

var bmpFilePath = Path.Combine(Path.GetTempPath(), "demo_banner.bmp");
await CreateSampleBmpAsync(bmpFilePath, width: 400, height: 200);

var uploadedTextFile  = await UploadFileAsync(http, textFilePath, "demo_document.txt", "text/plain");
var uploadedImageFile = await UploadFileAsync(http, bmpFilePath,  "demo_banner.bmp",   "image/bmp");
if (uploadedTextFile is null || uploadedImageFile is null)
    return;

Console.WriteLine($"   ✓ Đã tải tệp 1: [{uploadedTextFile.Id}] {uploadedTextFile.OriginalFileName} ({uploadedTextFile.SizeBytes} bytes)");
Console.WriteLine($"   ✓ Đã tải tệp 2: [{uploadedImageFile.Id}] {uploadedImageFile.OriginalFileName} ({uploadedImageFile.SizeBytes} bytes)");
Console.WriteLine();

// ─── 4. Đưa 3 job vào hàng đợi RabbitMQ qua POST /jobs ──────────────────────
Console.WriteLine("▶ [4] Tạo 3 job xử lý bất đồng bộ (POST /jobs → RabbitMQ file_processing_queue)...");

var job1 = await CreateJobAsync(http, uploadedTextFile.Id,  "Compress",      null);
var job2 = await CreateJobAsync(http, uploadedImageFile.Id, "Thumbnail",     null);
var job3 = await CreateJobAsync(http, uploadedImageFile.Id, "ConvertFormat", "webp");

if (job1 is null || job2 is null || job3 is null)
    return;

Console.ForegroundColor = ConsoleColor.Green;
Console.WriteLine($"   ✓ API phản hồi ngay (201 Created — không chờ xử lý xong):");
Console.ResetColor();
Console.WriteLine($"     - Job 1 [{job1.Id}] Compress      | Status = {job1.Status}");
Console.WriteLine($"     - Job 2 [{job2.Id}] Thumbnail     | Status = {job2.Status}");
Console.WriteLine($"     - Job 3 [{job3.Id}] ConvertFormat | Status = {job3.Status}");
Console.WriteLine("   ℹ Processing.Worker sẽ nhận 3 thông điệp từ RabbitMQ, xử lý tệp thật và lưu vào thư mục results/.");
Console.WriteLine();

// ─── 5. Tra cứu trạng thái job (GET /jobs/{id}) ─────────────────────────────
Console.WriteLine("▶ [5] Tra cứu trạng thái Job 1 bằng REST (GET /jobs/{id})...");
var jobDetail = await http.GetFromJsonAsync<JobDto>($"/jobs/{job1.Id}");
Console.WriteLine($"   ✓ Job [{jobDetail!.Id}] — Status: {jobDetail.Status} | File: {jobDetail.OriginalFileName}");
Console.WriteLine();

// ─── 6. Lấy danh sách tất cả jobs (GET /jobs) ───────────────────────────────
Console.WriteLine("▶ [6] Lấy danh sách jobs (GET /jobs)...");
var allJobs = await http.GetFromJsonAsync<List<JobDto>>("/jobs");
Console.WriteLine($"   ✓ Tổng số jobs: {allJobs?.Count ?? 0}");
foreach (var j in allJobs ?? [])
    Console.WriteLine($"     - [{j.Id}] {j.JobType} | Status={j.Status} | File={j.OriginalFileName}");
Console.WriteLine();

// ─── 7. Thử tải kết quả (Buổi 6 hàng đợi một chiều → Pending → 400) ──────────
Console.WriteLine("▶ [7] Kiểm tra GET /files/{id}/result — kỳ vọng 400 JOB_NOT_COMPLETED (hàng đợi một chiều Buổi 6)...");
var resultResponse = await http.GetAsync($"/files/{uploadedTextFile.Id}/result?jobId={job1.Id}");
Console.WriteLine($"   HTTP {(int)resultResponse.StatusCode} {resultResponse.StatusCode}");
if (!resultResponse.IsSuccessStatusCode)
{
    var err = await resultResponse.Content.ReadFromJsonAsync<ApiError>();
    Console.ForegroundColor = ConsoleColor.Yellow;
    Console.WriteLine($"   ⚠ {err?.Code}: {err?.Message}");
    Console.ResetColor();
}
Console.WriteLine();

// ─── 8. Gửi request sai JobType (kỳ vọng 400) ───────────────────────────────
Console.WriteLine("▶ [8] Gửi job với loại xử lý không hợp lệ — kỳ vọng 400...");
var badJobResponse = await http.PostAsJsonAsync("/jobs", new CreateJobRequest(
    uploadedTextFile.Id, "invalid_type"));
Console.WriteLine($"   HTTP {(int)badJobResponse.StatusCode} {badJobResponse.StatusCode}");
var badErr = await badJobResponse.Content.ReadFromJsonAsync<ApiError>();
Console.ForegroundColor = ConsoleColor.Yellow;
Console.WriteLine($"   ⚠ {badErr?.Code}: {badErr?.Message}");
Console.ResetColor();
Console.WriteLine();

// ─── 9. GraphQL — Truy vấn rút gọn (tránh over-fetching) ────────────────────
var compactQuery = """
query {
  files {
    id
    originalFileName
    sizeBytes
  }
}
""";
await SendGraphqlQueryAsync(
    http,
    "▶ [9] GraphQL — Truy vấn rút gọn danh sách tệp (chỉ id, originalFileName, sizeBytes)",
    compactQuery);

// ─── 10. GraphQL — Truy vấn tổng hợp & lồng quan hệ ─────────────────────────
var dashboardQuery = """
query {
  summary {
    totalFiles
    totalJobs
    pendingCount
    processingCount
    completedCount
    failedCount
  }
  jobs {
    id
    jobType
    status
    file {
      originalFileName
      contentType
    }
  }
}
""";
await SendGraphqlQueryAsync(
    http,
    "▶ [10] GraphQL — Truy vấn tổng hợp Dashboard (summary + jobs lồng file)",
    dashboardQuery);

// ─── 11. GraphQL — Truy vấn trường không hỗ trợ ─────────────────────────────
var invalidQuery = """
query {
  files {
    id
    storedPath
  }
}
""";
await SendGraphqlQueryAsync(
    http,
    "▶ [11] GraphQL — Truy vấn trường không hỗ trợ (kỳ vọng lỗi Schema)",
    invalidQuery);

Console.ForegroundColor = ConsoleColor.Green;
Console.WriteLine("✔ Demo Buổi 6 hoàn tất — File.Api đã đẩy Job vào RabbitMQ để Processing.Worker xử lý nền.");
Console.ResetColor();

// ─── Hàm tiện ích ────────────────────────────────────────────────────────────

static async Task<FileDto?> UploadFileAsync(
    HttpClient http,
    string     filePath,
    string     fileName,
    string     contentType)
{
    using var form        = new MultipartFormDataContent();
    using var fileContent = new StreamContent(File.OpenRead(filePath));
    fileContent.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue(contentType);
    form.Add(fileContent, "file", fileName);

    var response = await http.PostAsync("/files", form);
    if (response.StatusCode != HttpStatusCode.Created)
    {
        await PrintErrorAsync(response, $"POST /files ({fileName})");
        return null;
    }

    return await response.Content.ReadFromJsonAsync<FileDto>();
}

static async Task<JobDto?> CreateJobAsync(
    HttpClient http,
    Guid       fileId,
    string     jobType,
    string?    targetFormat)
{
    using var request = new HttpRequestMessage(HttpMethod.Post, "/jobs");
    request.Headers.Add("X-Correlation-Id", Guid.NewGuid().ToString());
    request.Content = JsonContent.Create(new CreateJobRequest(fileId, jobType, targetFormat));

    var response = await http.SendAsync(request);
    if (response.StatusCode != HttpStatusCode.Created)
    {
        await PrintErrorAsync(response, $"POST /jobs ({jobType})");
        return null;
    }

    return await response.Content.ReadFromJsonAsync<JobDto>();
}

static async Task CreateSampleBmpAsync(string outputPath, int width, int height)
{
    // Tạo ảnh BMP 24-bit hợp lệ (không nén) để kiểm thử ImageSharp Thumbnail & ConvertFormat
    var rowStride  = (width * 3 + 3) & ~3;
    var pixelBytes = rowStride * height;
    var fileSize   = 54 + pixelBytes;
    var data       = new byte[fileSize];

    // BITMAPFILEHEADER (14 bytes)
    data[0] = (byte)'B';
    data[1] = (byte)'M';
    BitConverter.TryWriteBytes(data.AsSpan(2, 4), fileSize);
    BitConverter.TryWriteBytes(data.AsSpan(10, 4), 54);

    // BITMAPINFOHEADER (40 bytes)
    BitConverter.TryWriteBytes(data.AsSpan(14, 4), 40);
    BitConverter.TryWriteBytes(data.AsSpan(18, 4), width);
    BitConverter.TryWriteBytes(data.AsSpan(22, 4), height);
    BitConverter.TryWriteBytes(data.AsSpan(26, 2), (short)1);
    BitConverter.TryWriteBytes(data.AsSpan(28, 2), (short)24);
    BitConverter.TryWriteBytes(data.AsSpan(34, 4), pixelBytes);

    // Dữ liệu điểm ảnh gradient đơn giản (BGR)
    for (var y = 0; y < height; y++)
    {
        var rowOffset = 54 + y * rowStride;
        for (var x = 0; x < width; x++)
        {
            var idx = rowOffset + x * 3;
            data[idx]     = (byte)(x * 255 / width);   // Blue
            data[idx + 1] = (byte)(y * 255 / height);  // Green
            data[idx + 2] = 180;                       // Red
        }
    }

    await File.WriteAllBytesAsync(outputPath, data);
}

static async Task SendGraphqlQueryAsync(HttpClient http, string title, string query)
{
    Console.WriteLine(title);

    var response = await http.PostAsJsonAsync("/graphql", new GraphqlRequest(query));
    var body     = await response.Content.ReadFromJsonAsync<GraphqlResponse>();

    if (body?.Errors is { Count: > 0 })
    {
        Console.ForegroundColor = ConsoleColor.Yellow;
        Console.WriteLine(
            $"   ⚠ GraphQL Errors (HTTP {(int)response.StatusCode}): {string.Join("; ", body.Errors.Select(e => e.Message))}");
        Console.ResetColor();
        Console.WriteLine();
        return;
    }

    if (!response.IsSuccessStatusCode)
    {
        await PrintErrorAsync(response, "POST /graphql");
        Console.WriteLine();
        return;
    }

    var formattedJson = JsonSerializer.Serialize(
        body?.Data,
        new JsonSerializerOptions { WriteIndented = true });
    Console.WriteLine(formattedJson);
    Console.WriteLine();
}

static async Task PrintErrorAsync(HttpResponseMessage response, string action)
{
    Console.ForegroundColor = ConsoleColor.Red;
    Console.WriteLine($"   ✗ [{action}] HTTP {(int)response.StatusCode}");
    Console.WriteLine($"     {await response.Content.ReadAsStringAsync()}");
    Console.ResetColor();
}
