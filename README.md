# Hệ Thống Xử Lý Tệp Bất Đồng Bộ

**Học phần:** Phát triển ứng dụng phân tán  
**Đề tài 05:** Hệ thống xử lý tệp bất đồng bộ  
**Sinh viên:** Nguyễn Trung Sáng

---

## Mô tả dự án

Hệ thống cho phép người dùng tải tệp lên và yêu cầu xử lý nền (`Compress`, `Thumbnail`, `ConvertFormat`). `File.Api` tiếp nhận yêu cầu qua REST, đóng gói thông điệp `JobQueuedMessage` vào hàng đợi bền vững `file_processing_queue` trên **RabbitMQ** rồi phản hồi ngay lập tức cho client. Dịch vụ nền **`Processing.Worker`** lắng nghe hàng đợi, xử lý tệp thật bằng `System.IO.Compression` và `SkiaSharp`, lưu kết quả vào thư mục chia sẻ và xác nhận thủ công (`BasicAckAsync`).

Ngoài luồng hàng đợi bất đồng bộ, hệ thống vẫn duy trì điểm cuối GraphQL (`/graphql`), SignalR Hub (`/hubs/job-status`) và dịch vụ gRPC nội bộ (`File.GrpcService`) đã xây dựng ở các buổi trước.

Kiến trúc hệ thống (hiện tại):

```
Client ──HTTP/REST + GraphQL──▶  File.Api  ──(Put, Persistent)──▶  RabbitMQ (file_processing_queue)
   │                                │                                         │
   │ ◀──SignalR (Hub)───────────────┘                                         ▼ (Consume, autoAck=false)
   │                                                                   Processing.Worker
   └────────────────── [File Storage: uploads/ & results/] ◀──────────────────┘
```

> **Trạng thái hiện tại (Buổi 6):** Đã hoàn chỉnh luồng Producer (`File.Api` + `RabbitMqPublisher`) → Broker (`RabbitMQ`) → Consumer (`Processing.Worker` xử lý tệp thật). Lưu trữ metadata hiện tại  vẫn dùng `InMemoryAppStore` và hàng đợi chạy một chiều (chưa có sự kiện phản hồi từ Worker về API).

---

## Cấu trúc thư mục

```
AsyncFileProcessor/
├── AsyncFileProcessor.sln
├── src/
│   ├── Shared.Contracts/                ← DTOs, Constants, Messages dùng chung
│   │   ├── Constants/
│   │   │   ├── JobStatuses.cs           ← Pending, Processing, Completed, Failed
│   │   │   └── JobTypes.cs              ← Thumbnail, ConvertFormat, Compress
│   │   ├── Dtos/
│   │   │   ├── ApiError.cs
│   │   │   ├── FileDtos.cs
│   │   │   ├── JobDtos.cs
│   │   │   └── GraphqlDtos.cs           ← GraphqlRequest/Response, SystemSummaryDto
│   │   └── Messaging/
│   │       ├── JobQueuedMessage.cs      ← Thông điệp đưa vào hàng đợi RabbitMQ
│   │       ├── JobStatusMessage.cs      ← Thông điệp SignalR
│   │       └── QueueNames.cs            ← Hằng số tên hàng đợi (file_processing_queue)
│   │
│   ├── File.Api/                        ← API hướng máy khách (Minimal API .NET 9 + Producer)
│   │   ├── Data/
│   │   │   ├── AppStore.cs              ← IAppStore + InMemoryAppStore
│   │   │   └── Entities/                ← FileEntity, JobEntity
│   │   ├── Endpoints/
│   │   │   ├── FileEndpoints.cs         ← POST/GET /files, GET /files/{id}/result
│   │   │   └── JobEndpoints.cs          ← POST /jobs đẩy RabbitMQ + GET /jobs
│   │   ├── GraphQL/                     ← Điểm cuối GraphQL (/graphql)
│   │   ├── Hubs/                        ← SignalR Hubs (/hubs/job-status)
│   │   ├── Messaging/
│   │   │   └── RabbitMqPublisher.cs     ← Producer gửi JobQueuedMessage vào RabbitMQ
│   │   └── Program.cs                   ← Đăng ký DI, CorrelationId, /health
│   │
│   ├── Processing.Worker/               ← Dịch vụ xử lý nền RabbitMQ Consumer (Buổi 6)
│   │   ├── Services/
│   │   │   └── FileProcessorService.cs  ← Xử lý thật: Compress, Thumbnail, ConvertFormat
│   │   ├── Worker.cs                    ← BackgroundService lắng nghe queue, Ack/Nack thủ công
│   │   ├── appsettings.json
│   │   ├── appsettings.Development.json
│   │   └── Program.cs
│   │
│   ├── File.GrpcService/                ← Dịch vụ gRPC nội bộ (Buổi 5)
│   │   ├── Protos/file_processing.proto
│   │   └── Services/FileProcessorGrpcService.cs
│   │
│   └── File.Client/                     ← Console Client kiểm thử toàn bộ luồng
│       └── Program.cs                   ← Demo 11 bước: Health, SignalR, Upload, RabbitMQ, GraphQL
└── README.md
```

---

## API & Giao tiếp

### 1. RESTful API (`File.Api`)

| Method | Endpoint | Mô tả | HTTP Response |
|--------|----------|-------|---------------|
| `GET`  | `/` | Kiểm tra thông tin dịch vụ và cấu hình queue | `200 OK` |
| `GET`  | `/health` | Health check kiểm tra kết nối `RabbitMQ` và `File.GrpcService` | `200 OK` |
| `POST` | `/files` | Tải tệp lên (`multipart/form-data`) | `201 Created` |
| `GET`  | `/files` | Danh sách tệp | `200 OK` |
| `GET`  | `/files/{id}` | Chi tiết tệp | `200` / `404` |
| `GET`  | `/files/{id}/result` | Tải tệp kết quả (hỗ trợ `?jobId=`) | `200` / `400` / `404` |
| `POST` | `/jobs` | Tạo job (`Pending`) và đẩy `JobQueuedMessage` vào RabbitMQ | `201` / `503` |
| `GET`  | `/jobs` | Danh sách jobs | `200 OK` |
| `GET`  | `/jobs/{id}` | Trạng thái job | `200` / `404` |

### 2. Hàng đợi RabbitMQ & `Processing.Worker` (Buổi 6)

- **Queue:** `file_processing_queue` (`durable: true`, `exclusive: false`, `autoDelete: false`).
- **Message:** `JobQueuedMessage` tuần tự hóa UTF-8 JSON với `ContentType = "application/json"`, `Persistent = true`, `CorrelationId` lấy từ Header `X-Correlation-Id`.
- **Consumer (`Processing.Worker`):**
  - Tự động kết nối lại nếu RabbitMQ chưa khởi động xong (`ConnectWithRetryAsync` + `AutomaticRecoveryEnabled = true`).
  - Thiết lập `BasicQosAsync(prefetchCount: 1)` hỗ trợ chạy nhiều Worker cạnh tranh (Competing Consumers).
  - Xác nhận thủ công (`autoAck: false`): `BasicAckAsync` khi xử lý xong, `BasicNackAsync(..., requeue: false)` khi payload hỏng hoặc thiếu tệp nguồn, `BasicNackAsync(..., requeue: true)` khi lỗi tạm thời.
- **Xử lý tệp thật (`FileProcessorService`):**
  - `Compress`: Nén tệp gốc thành `.zip` kèm `manifest.txt` bằng `ZipArchive`.
  - `Thumbnail`: Thu nhỏ ảnh về chiều rộng `320px` giữ tỷ lệ bằng `SkiaSharp` (xuất `.png`); tự động đóng gói metadata nếu tệp không phải ảnh.
  - `ConvertFormat`: Chuyển đổi định dạng ảnh sang `.webp` / `.jpg` / `.png`; tự động fallback nếu tệp không phải ảnh.

### 3. SignalR & GraphQL (`File.Api`)

- **SignalR Hub:** `/hubs/job-status` (`WatchJob(jobId)` → `JobStatusChanged`).
- **GraphQL:** `POST /graphql` & Nitro IDE tại `GET /graphql`.

---

## Hướng dẫn chạy

### Yêu cầu
- [.NET 9 SDK](https://dotnet.microsoft.com/download)
- [Docker](https://www.docker.com/) (để chạy RabbitMQ broker) hoặc RabbitMQ cục bộ trên cổng `5672`

### Chạy hệ thống (4 terminal)

**Terminal 1 — Khởi động RabbitMQ (Docker):**

```bash
docker run --name asyncfile-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:management
```
> Giao diện quản trị RabbitMQ Management UI: `http://localhost:15672` (tài khoản `guest` / `guest`).

**Terminal 2 — Khởi động dịch vụ xử lý nền (`Processing.Worker`):**

```bash
dotnet run --project src/Processing.Worker
```
> Có thể mở thêm terminal chạy thêm một tiến trình `Processing.Worker` nữa để quan sát cơ chế Competing Consumers (chia tải giữa nhiều Worker).

**Terminal 3 — Khởi động API (`File.Api`):**

```bash
dotnet run --project src/File.Api --urls http://localhost:5000
```

**Terminal 4 — Chạy Client demo 11 bước:**

```bash
dotnet run --project src/File.Client -- http://localhost:5000
```

### Kịch bản kiểm thử đề xuất

1. **Hoạt động bình thường:** `File.Client` trả về `201 Created` ngay lập tức; sau vài giây ở cửa sổ `Processing.Worker` xuất hiện log hoàn tất 3 job (`Compress`, `Thumbnail`, `ConvertFormat`) và tạo 3 tệp kết quả trong `D:/app/storage/results/`.
2. **Tách rời thời gian (Worker dừng):** Dừng `Processing.Worker`, chạy `File.Client` để đẩy job mới → `File.Api` vẫn trả `201 Created`, thông điệp nằm bền vững trong `file_processing_queue`. Khi bật lại `Processing.Worker`, toàn bộ job tồn đọng tự động được lấy ra xử lý.
3. **Nhiều Worker cạnh tranh:** Mở 2 terminal cùng chạy `dotnet run --project src/Processing.Worker` rồi chạy `File.Client` gửi 3 job → quan sát 3 job được phân phối luân phiên giữa 2 Worker mà không trùng lặp.
