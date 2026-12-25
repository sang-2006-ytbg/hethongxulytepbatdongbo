# Hệ Thống Xử Lý Tệp Bất Đồng Bộ

**Học phần:** Phát triển ứng dụng phân tán  
**Đề tài 05:** Hệ thống xử lý tệp bất đồng bộ  
**Sinh viên:** Nguyễn Trung Sáng

---

## Mô tả dự án

Hệ thống cho phép người dùng tải tệp lên và yêu cầu xử lý nền (`Compress`, `Thumbnail`, `ConvertFormat`). Kiến trúc kết hợp đa mô hình giao tiếp (MEP) phân tán:

1. **RESTful API & GraphQL (`File.Api`):** Tiếp nhận tệp và tạo job (`Pending`), trả ngay `201 Created`, đồng thời hỗ trợ truy vấn linh hoạt theo trường qua `/graphql`.
2. **Hàng đợi bất đồng bộ (`RabbitMQ Queue: file_processing_queue`):** Tách rời `File.Api` và `Processing.Worker` về mặt thời gian; `Processing.Worker` xử lý tệp thật (`ZipArchive`, `SkiaSharp`) và xác nhận thủ công (`BasicAckAsync`).
3. **Kiến trúc hướng sự kiện & Pub/Sub (`RabbitMQ Topic Exchange: file.events`):** Sau mỗi chuyển đổi trạng thái (`job.processing`, `job.completed`, `job.failed`), `Processing.Worker` phát sự kiện `JobStatusChangedEvent` lên Topic Exchange trước khi Ack. Nhiều subscriber độc lập (`File.Api` và `Audit.Subscriber`) cùng nhận bản sao sự kiện mà không phụ thuộc trực tiếp vào Worker.
4. **Thời gian thực (`SignalR Hub: /hubs/job-status`):** `JobEventsSubscriber` trong `File.Api` cập nhật kho trạng thái (kèm khử trùng lặp bằng `EventId`) và đẩy cập nhật thời gian thực tới client đang theo dõi job qua SignalR, khép kín vòng phản hồi.

Kiến trúc hệ thống (hiện tại):

```
Client ──HTTP/REST + GraphQL──▶ File.Api ──(Put, Persistent)──▶ RabbitMQ Queue (file_processing_queue)
  ▲                                │ ▲                                        │
  │                                │ │ (Subscribe: job.*)                     ▼ (Consume, autoAck=false)
  └── SignalR (JobStatusChanged) ──┘ │                                 Processing.Worker
                                     │                                        │ (Publish Events)
                                     └────── RabbitMQ Topic Exchange ◀────────┘
                                                  (file.events)
                                                       │
                                                       ▼ (Subscribe: job.* / job.completed / #)
                                                Audit.Subscriber (độc lập)
```

> **Trạng thái hiện tại (Buổi 7):** Hoàn thiện vòng phản hồi hướng sự kiện (EDA + Pub/Sub qua RabbitMQ Topic Exchange), khử trùng lặp bằng `EventId`, đẩy kết quả thời gian thực qua SignalR và cho phép client tải kết quả thật qua `GET /files/{id}/result`. Lưu trữ metadata hiện vẫn dùng `InMemoryAppStore` thread-safe.

---

## Cấu trúc thư mục

```
AsyncFileProcessor/
├── AsyncFileProcessor.sln
├── src/
│   ├── Shared.Contracts/                ← DTOs, Constants, Queue & Event Contracts
│   │   ├── Constants/
│   │   │   ├── JobStatuses.cs           ← Pending, Processing, Completed, Failed
│   │   │   └── JobTypes.cs              ← Thumbnail, ConvertFormat, Compress
│   │   ├── Dtos/
│   │   │   ├── ApiError.cs
│   │   │   ├── FileDtos.cs
│   │   │   ├── JobDtos.cs
│   │   │   └── GraphqlDtos.cs
│   │   └── Messaging/
│   │       ├── QueueNames.cs            ← Hàng đợi công việc (file_processing_queue)
│   │       ├── EventBusNames.cs         ← Topic Exchange (file.events) & RoutingKeys (job.*)
│   │       ├── JobQueuedMessage.cs      ← Thông điệp đẩy job vào hàng đợi
│   │       ├── JobStatusChangedEvent.cs ← Sự kiện EDA (EventId, EventType, Version, kết quả)
│   │       └── JobStatusMessage.cs      ← Thông điệp SignalR
│   │
│   ├── File.Api/                        ← API hướng máy khách (Minimal API .NET 9)
│   │   ├── Data/
│   │   │   ├── AppStore.cs              ← IAppStore + InMemoryAppStore (thread-safe clone)
│   │   │   └── Entities/                ← FileEntity, JobEntity
│   │   ├── Endpoints/
│   │   │   ├── FileEndpoints.cs         ← POST/GET /files, GET /files/{id}/result
│   │   │   └── JobEndpoints.cs          ← POST /jobs đẩy RabbitMQ + GET /jobs
│   │   ├── GraphQL/                     ← Điểm cuối GraphQL (/graphql)
│   │   ├── Hubs/                        ← SignalR Hubs (/hubs/job-status)
│   │   ├── Messaging/
│   │   │   ├── RabbitMqConnectionHelper.cs
│   │   │   ├── RabbitMqPublisher.cs     ← Producer gửi JobQueuedMessage
│   │   │   └── JobEventsSubscriber.cs   ← Subscriber nhận sự kiện → Store + SignalR bridge
│   │   └── Program.cs
│   │
│   ├── Processing.Worker/               ← Dịch vụ xử lý nền & Event Publisher (Buổi 6–7)
│   │   ├── Services/
│   │   │   ├── FileProcessorService.cs  ← Xử lý thật: Compress, Thumbnail, ConvertFormat
│   │   │   └── JobEventPublisher.cs     ← Phát job.processing / job.completed / job.failed
│   │   ├── Worker.cs
│   │   ├── appsettings.json
│   │   ├── appsettings.Development.json
│   │   └── Program.cs
│   │
│   ├── Audit.Subscriber/                ← Subscriber Pub/Sub độc lập ghi audit & thống kê (Buổi 7)
│   │   ├── AuditWorker.cs               ← Nhận bản sao sự kiện theo pattern (job.*, job.completed, #)
│   │   ├── appsettings.json
│   │   ├── appsettings.Development.json
│   │   └── Program.cs
│   │
│   ├── File.GrpcService/                ← Dịch vụ gRPC nội bộ (Buổi 5)
│   │   ├── Protos/file_processing.proto
│   │   └── Services/FileProcessorGrpcService.cs
│   │
│   └── File.Client/                     ← Console Client kiểm thử toàn bộ luồng
│       └── Program.cs                   ← Demo 12 bước: Health, SignalR, Queue, Pub/Sub, tải file, GraphQL
└── README.md
```

---

## Hợp đồng Pub/Sub & Giao tiếp (Buổi 7)

| Thành phần | Giá trị / Kênh | Vai trò |
|---|---|---|
| Topic Exchange | `file.events` (`durable: true`) | Điểm phát sự kiện trung tâm từ `Processing.Worker` |
| Routing Keys | `job.processing`, `job.completed`, `job.failed` | Phân cấp chủ đề theo trạng thái job |
| Subscriber Queue (`File.Api`) | `file.api.job-events` (bind `job.*`, `durable: true`) | Cập nhật `IAppStore` và đẩy SignalR `JobStatusChanged` |
| Subscriber Queue (`Audit.Subscriber`) | `file.audit.<pattern>.<id>` (bind theo tham số CLI) | Thống kê & ghi log độc lập, chứng minh 1-nhiều fan-out |
| Idempotency & Versioning | `EventId` (`ConcurrentDictionary`) & `Version = "1.0"` | Chống xử lý trùng khi RabbitMQ giao lại thông điệp |

---

## Hướng dẫn chạy

### Yêu cầu
- [.NET 9 SDK](https://dotnet.microsoft.com/download)
- [Docker](https://www.docker.com/) (để chạy RabbitMQ broker) hoặc RabbitMQ cục bộ trên cổng `5672`

### Chạy hệ thống (5 terminal để quan sát đầy đủ Pub/Sub nhiều bên nhận)

**Terminal 1 — Khởi động RabbitMQ (Docker):**

```bash
docker run --name asyncfile-rabbitmq --rm -p 5672:5672 -p 15672:15672 rabbitmq:management
```

**Terminal 2 — Khởi động dịch vụ xử lý nền (`Processing.Worker`):**

```bash
dotnet run --project src/Processing.Worker
```

**Terminal 3 — Khởi động Subscriber độc lập (`Audit.Subscriber`, tùy chọn truyền pattern định tuyến):**

```bash
dotnet run --project src/Audit.Subscriber -- job.*
# Hoặc chỉ lắng nghe sự kiện hoàn tất:
# dotnet run --project src/Audit.Subscriber -- job.completed
```

**Terminal 4 — Khởi động API (`File.Api`):**

```bash
dotnet run --project src/File.Api --urls http://localhost:5000
```

**Terminal 5 — Chạy Client demo 12 bước (khép kín vòng phản hồi thời gian thực & tải kết quả):**

```bash
dotnet run --project src/File.Client -- http://localhost:5000
```
