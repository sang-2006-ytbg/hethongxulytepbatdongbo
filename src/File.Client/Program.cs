using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR.Client;
using Shared.Contracts.Dtos;
using Shared.Contracts.Messaging;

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

// ─── 2. Kết nối SignalR Hub (cầu nối nhận kết quả từ Topic Exchange) ─────────
Console.WriteLine("▶ [2] Kết nối SignalR tới /hubs/job-status...");

var jobWaiters = new ConcurrentDictionary<Guid, TaskCompletionSource<string>>();

await using var connection = new HubConnectionBuilder()
    .WithUrl($"{apiBaseUrl}/hubs/job-status")
    .WithAutomaticReconnect()
    .Build();

connection.On<JobStatusMessage>("JobStatusChanged", message =>
{
    var color = message.Status switch
    {
        "Processing" => ConsoleColor.Yellow,
        "Completed"  => ConsoleColor.Green,
        "Failed"     => ConsoleColor.Red,
        _            => ConsoleColor.Gray,
    };

    var extra = message.ResultFileName is not null
        ? $" → Kết quả: {message.ResultFileName} ({message.ResultSizeBytes} bytes)"
        : message.ErrorMessage is not null
            ? $" → Lỗi: {message.ErrorMessage}"
            : string.Empty;

    Console.ForegroundColor = color;
    Console.WriteLine(
        $"   ◉ [SignalR] Job {message.JobId} → {message.Status} lúc {message.UpdatedAt:HH:mm:ss}{extra}");
    Console.ResetColor();

    if (message.Status is "Completed" or "Failed")
    {
        var tcs = jobWaiters.GetOrAdd(message.JobId, _ => new TaskCompletionSource<string>(
            TaskCreationOptions.RunContinuationsAsynchronously));
        tcs.TrySetResult(message.Status);
    }
});

connection.Reconnecting += _ => { Console.WriteLine("   [Lifecycle] SignalR đang kết nối lại..."); return Task.CompletedTask; };
connection.Reconnected  += _ => { Console.WriteLine("   [Lifecycle] SignalR đã kết nối lại.");    return Task.CompletedTask; };
connection.Closed       += _ => { Console.WriteLine("   [Lifecycle] Kết nối SignalR đã đóng.");   return Task.CompletedTask; };

await connection.StartAsync();
Console.WriteLine($"   ✓ SignalR Hub sẵn sàng (ConnectionId: {connection.ConnectionId![..8]}…)");
Console.WriteLine();

// ─── 3. Tải tệp lên (POST /files) qua multipart/form-data ───────────────────
Console.WriteLine("▶ [3] Tải tệp văn bản và tệp ảnh mẫu lên hệ thống (POST /files)...");

var textFilePath = Path.Combine(Path.GetTempPath(), "demo_document.txt");
await File.WriteAllTextAsync(textFilePath,
    "FILE NÀY DÙNG ĐỂ DEMO — Hệ thống xử lý tệp bất đồng bộ (Buổi 7: EDA & Pub/Sub)\nSinh viên: Nguyễn Trung Sáng");

var bmpFilePath = Path.Combine(Path.GetTempPath(), "demo_banner.bmp");
await CreateSampleBmpAsync(bmpFilePath, width: 400, height: 200);

var uploadedTextFile  = await UploadFileAsync(http, textFilePath, "demo_document.txt", "text/plain");
var uploadedImageFile = await UploadFileAsync(http, bmpFilePath,  "demo_banner.bmp",   "image/bmp");
if (uploadedTextFile is null || uploadedImageFile is null)
    return;

Console.WriteLine($"   ✓ Đã tải tệp 1: [{uploadedTextFile.Id}] {uploadedTextFile.OriginalFileName} ({uploadedTextFile.SizeBytes} bytes)");
Console.WriteLine($"   ✓ Đã tải tệp 2: [{uploadedImageFile.Id}] {uploadedImageFile.OriginalFileName} ({uploadedImageFile.SizeBytes} bytes)");
Console.WriteLine();

// ─── 4. Đưa 3 job vào hàng đợi RabbitMQ & đăng ký WatchJob trên SignalR ─────
Console.WriteLine("▶ [4] Tạo 3 job (POST /jobs → RabbitMQ) và đăng ký theo dõi qua SignalR...");

var job1 = await CreateAndWatchAsync(http, connection, jobWaiters, uploadedTextFile.Id,  "Compress",      null);
var job2 = await CreateAndWatchAsync(http, connection, jobWaiters, uploadedImageFile.Id, "Thumbnail",     null);
var job3 = await CreateAndWatchAsync(http, connection, jobWaiters, uploadedImageFile.Id, "ConvertFormat", "webp");

if (job1 is null || job2 is null || job3 is null)
    return;

var createdJobs = new[] { job1, job2, job3 };

Console.ForegroundColor = ConsoleColor.Green;
Console.WriteLine("   ✓ API phản hồi ngay (201 Created — trạng thái ban đầu: Pending):");
Console.ResetColor();
foreach (var job in createdJobs)
    Console.WriteLine($"     - Job [{job.Id}] {job.JobType,-13} | Status = {job.Status}");
Console.WriteLine();

// ─── 5. Chờ vòng phản hồi EDA: Worker → file.events → File.Api → SignalR ──────
Console.WriteLine("▶ [5] Đang chờ thông báo thời gian thực (Worker → Topic Exchange → File.Api → SignalR):");
var allDoneTask = Task.WhenAll(createdJobs.Select(j => jobWaiters[j.Id].Task));
var completed   = await Task.WhenAny(allDoneTask, Task.Delay(TimeSpan.FromSeconds(25)));

if (completed != allDoneTask)
{
    Console.ForegroundColor = ConsoleColor.Yellow;
    Console.WriteLine("   ⚠ Quá thời gian chờ thông báo SignalR (25s). Kiểm tra Processing.Worker đã chạy chưa.");
    Console.ResetColor();
}
Console.WriteLine();

// ─── 6. Xác nhận trạng thái cuối bằng REST (GET /jobs/{id}) ─────────────────
Console.WriteLine("▶ [6] Xác nhận trạng thái cuối qua REST (GET /jobs/{id})...");
foreach (var job in createdJobs)
{
    var latest = await http.GetFromJsonAsync<JobDto>($"/jobs/{job.Id}");
    Console.ForegroundColor = latest?.Status == "Completed" ? ConsoleColor.Green : ConsoleColor.Yellow;
    Console.WriteLine(
        $"   ✓ Job [{latest!.Id}] {latest.JobType,-13} | Status={latest.Status} | Result={latest.ResultFileName} ({latest.ResultSizeBytes} bytes)");
    Console.ResetColor();
}
Console.WriteLine();

// ─── 7. Tải kết quả đã xử lý (GET /files/{id}/result?jobId=...) ────────────
Console.WriteLine("▶ [7] Tải cả 3 tệp kết quả đã xử lý từ File.Api...");
foreach (var job in createdJobs)
{
    var resultResponse = await http.GetAsync($"/files/{job.FileId}/result?jobId={job.Id}");
    if (resultResponse.IsSuccessStatusCode)
    {
        var bytes    = await resultResponse.Content.ReadAsByteArrayAsync();
        var fileName = resultResponse.Content.Headers.ContentDisposition?.FileNameStar
                       ?? resultResponse.Content.Headers.ContentDisposition?.FileName
                       ?? "result";
        Console.ForegroundColor = ConsoleColor.Green;
        Console.WriteLine($"   ✓ Tải thành công HTTP {(int)resultResponse.StatusCode}: {fileName} ({bytes.Length} bytes)");
        Console.ResetColor();
    }
    else
    {
        var err = await resultResponse.Content.ReadFromJsonAsync<ApiError>();
        Console.ForegroundColor = ConsoleColor.Yellow;
        Console.WriteLine($"   ⚠ HTTP {(int)resultResponse.StatusCode} {err?.Code}: {err?.Message}");
        Console.ResetColor();
    }
}
Console.WriteLine();

// ─── 8. Lấy danh sách tất cả jobs (GET /jobs) ───────────────────────────────
Console.WriteLine("▶ [8] Lấy danh sách jobs (GET /jobs)...");
var allJobs = await http.GetFromJsonAsync<List<JobDto>>("/jobs");
Console.WriteLine($"   ✓ Tổng số jobs: {allJobs?.Count ?? 0}");
foreach (var j in allJobs ?? [])
    Console.WriteLine($"     - [{j.Id}] {j.JobType} | Status={j.Status} | File={j.OriginalFileName}");
Console.WriteLine();

// ─── 9. Gửi request sai JobType (kỳ vọng 400) ───────────────────────────────
Console.WriteLine("▶ [9] Gửi job với loại xử lý không hợp lệ — kỳ vọng 400...");
var badJobResponse = await http.PostAsJsonAsync("/jobs", new CreateJobRequest(
    uploadedTextFile.Id, "invalid_type"));
Console.WriteLine($"   HTTP {(int)badJobResponse.StatusCode} {badJobResponse.StatusCode}");
var badErr = await badJobResponse.Content.ReadFromJsonAsync<ApiError>();
Console.ForegroundColor = ConsoleColor.Yellow;
Console.WriteLine($"   ⚠ {badErr?.Code}: {badErr?.Message}");
Console.ResetColor();
Console.WriteLine();

// ─── 10. GraphQL — Truy vấn rút gọn (tránh over-fetching) ───────────────────
var compactQuery = """
query {
  files {
    id
    originalFileName
    sizeBytes
    hasResult
  }
}
""";
await SendGraphqlQueryAsync(
    http,
    "▶ [10] GraphQL — Truy vấn rút gọn danh sách tệp (id, originalFileName, sizeBytes, hasResult)",
    compactQuery);

// ─── 11. GraphQL — Truy vấn tổng hợp & lồng quan hệ ─────────────────────────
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
  jobs(status: "Completed") {
    id
    jobType
    status
    resultFileName
    resultSizeBytes
    downloadUrl
    file {
      originalFileName
      contentType
    }
  }
}
""";
await SendGraphqlQueryAsync(
    http,
    "▶ [11] GraphQL — Truy vấn tổng hợp Dashboard (summary + jobs Completed lồng file)",
    dashboardQuery);

// ─── 12. GraphQL — Truy vấn trường không hỗ trợ ─────────────────────────────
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
    "▶ [12] GraphQL — Truy vấn trường không hỗ trợ (kỳ vọng lỗi Schema)",
    invalidQuery);

Console.ForegroundColor = ConsoleColor.Green;
Console.WriteLine("✔ Demo Buổi 7 hoàn tất — Luồng khép kín REST → RabbitMQ Queue → Worker → Topic Exchange → SignalR hoạt động đúng chuẩn.");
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

static async Task<JobDto?> CreateAndWatchAsync(
    HttpClient                                            http,
    HubConnection                                         connection,
    ConcurrentDictionary<Guid, TaskCompletionSource<string>> waiters,
    Guid                                                  fileId,
    string                                                jobType,
    string?                                               targetFormat)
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

    var job = await response.Content.ReadFromJsonAsync<JobDto>();
    if (job is null) return null;

    waiters.TryAdd(job.Id, new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously));
    await connection.InvokeAsync("WatchJob", job.Id.ToString());
    return job;
}

static async Task CreateSampleBmpAsync(string outputPath, int width, int height)
{
    // Tạo ảnh BMP 24-bit hợp lệ (không nén) để kiểm thử SkiaSharp Thumbnail & ConvertFormat
    var rowStride  = (width * 3 + 3) & ~3;
    var pixelBytes = rowStride * height;
    var fileSize   = 54 + pixelBytes;
    var data       = new byte[fileSize];

    data[0] = (byte)'B';
    data[1] = (byte)'M';
    BitConverter.TryWriteBytes(data.AsSpan(2, 4), fileSize);
    BitConverter.TryWriteBytes(data.AsSpan(10, 4), 54);

    BitConverter.TryWriteBytes(data.AsSpan(14, 4), 40);
    BitConverter.TryWriteBytes(data.AsSpan(18, 4), width);
    BitConverter.TryWriteBytes(data.AsSpan(22, 4), height);
    BitConverter.TryWriteBytes(data.AsSpan(26, 2), (short)1);
    BitConverter.TryWriteBytes(data.AsSpan(28, 2), (short)24);
    BitConverter.TryWriteBytes(data.AsSpan(34, 4), pixelBytes);

    for (var y = 0; y < height; y++)
    {
        var rowOffset = 54 + y * rowStride;
        for (var x = 0; x < width; x++)
        {
            var idx = rowOffset + x * 3;
            data[idx]     = (byte)(x * 255 / width);
            data[idx + 1] = (byte)(y * 255 / height);
            data[idx + 2] = 180;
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
