# Hệ Thống Xử Lý Tệp Bất Đồng Bộ

**Học phần:** Phát triển ứng dụng phân tán  
**Đề tài 05:** Hệ thống xử lý tệp bất đồng bộ  
**Sinh viên:** Nguyễn Trung Sáng

---

## Mô tả dự án

Hệ thống cho phép người dùng tải tệp lên và yêu cầu xử lý nền (nén tệp, tạo thumbnail, chuyển định dạng). `File.Api` tiếp nhận yêu cầu qua REST, gọi dịch vụ nội bộ `File.GrpcService` qua gRPC (HTTP/2 + Protocol Buffers), đẩy cập nhật trạng thái thời gian thực tới client qua SignalR và cung cấp điểm cuối GraphQL cho phép truy vấn dữ liệu linh hoạt theo trường.

Kiến trúc hệ thống (hiện tại):

```
Client ──HTTP/REST + GraphQL──▶  File.Api  ──gRPC (HTTP/2 + Protobuf)──▶  File.GrpcService
   │                                │                                            │
   │ ◀──SignalR (push)─────────── [Hub]                                    [File Storage]
   │                                                                             ▲
   └──────── GET /files/{id}/result ◀────────────────────────────────────────────┘
```

> **Trạng thái hiện tại (Buổi 5):** Hai dịch vụ chạy độc lập (`File.Api` và `File.GrpcService`) giao tiếp nội bộ qua gRPC dựa trên hợp đồng `.proto`, kết hợp RESTful API, SignalR và GraphQL. Lưu trữ metadata hiện tại vẫn dùng `InMemoryAppStore`.

---

## Cấu trúc thư mục

```
AsyncFileProcessor/
├── AsyncFileProcessor.sln
├── src/
│   ├── Shared.Contracts/            ← DTOs, Constants, Messages dùng chung
│   │   ├── Constants/
│   │   │   ├── JobStatuses.cs       ← Pending, Processing, Completed, Failed
│   │   │   └── JobTypes.cs          ← Thumbnail, ConvertFormat, Compress
│   │   ├── Dtos/
│   │   │   ├── ApiError.cs
│   │   │   ├── FileDtos.cs
│   │   │   ├── JobDtos.cs
│   │   │   └── GraphqlDtos.cs       ← GraphqlRequest/Response, SystemSummaryDto
│   │   └── Messaging/
│   │       ├── JobQueuedMessage.cs
│   │       └── JobStatusMessage.cs  ← Thông điệp SignalR
│   │
│   ├── File.Api/                    ← API hướng máy khách (Minimal API .NET 9 + gRPC Client)
│   │   ├── Data/
│   │   │   ├── AppStore.cs          ← IAppStore + InMemoryAppStore
│   │   │   └── Entities/            ← FileEntity, JobEntity
│   │   ├── Endpoints/
│   │   │   ├── FileEndpoints.cs     ← POST/GET /files, GET /files/{id}/result
│   │   │   └── JobEndpoints.cs      ← POST/GET /jobs + gọi gRPC & SignalR push
│   │   ├── GraphQL/                 ← Điểm cuối GraphQL (/graphql)
│   │   │   ├── Query.cs             ← files, file, jobs, job, summary
│   │   │   └── Types/
│   │   │       ├── FileGql.cs
│   │   │       └── JobGql.cs
│   │   ├── Hubs/                    ← SignalR Hubs (/hubs/job-status)
│   │   │   ├── JobStatusHub.cs
│   │   │   └── JobGroups.cs
│   │   └── Program.cs               ← Đăng ký DI: REST, SignalR, GraphQL, GrpcChannel
│   │
│   ├── File.GrpcService/            ← Dịch vụ gRPC nội bộ xử lý tệp (Buổi 5)
│   │   ├── Protos/
│   │   │   └── file_processing.proto ← Hợp đồng Proto3 (FileProcessor: Ping, ProcessFile)
│   │   ├── Services/
│   │   │   └── FileProcessorGrpcService.cs ← Xử lý nén .zip và phản hồi gRPC
│   │   ├── appsettings.json         ← Kestrel Http2 + Storage:RootPath
│   │   └── Program.cs
│   │
│   └── File.Client/                 ← Console Client gọi REST + SignalR + GraphQL
│       └── Program.cs               ← Demo 13 bước kiểm chứng toàn bộ luồng
└── README.md
```

---

## API & Giao tiếp

### 1. RESTful API (`File.Api`)

| Method | Endpoint | Mô tả | HTTP Response |
|--------|----------|-------|---------------|
| `GET`  | `/` | Kiểm tra thông tin dịch vụ | `200 OK` |
| `GET`  | `/health` | Health check kèm trạng thái ping tới `File.GrpcService` | `200 OK` |
| `POST` | `/files` | Tải tệp lên (`multipart/form-data`) | `201 Created` |
| `GET`  | `/files` | Danh sách tệp | `200 OK` |
| `GET`  | `/files/{id}` | Chi tiết tệp | `200` / `404` |
| `GET`  | `/files/{id}/result` | Tải tệp kết quả (hỗ trợ `?jobId=`) | `200` / `400` / `404` |
| `POST` | `/jobs` | Tạo job xử lý và chuyển sang `File.GrpcService` | `201 Created` |
| `GET`  | `/jobs` | Danh sách jobs | `200 OK` |
| `GET`  | `/jobs/{id}` | Trạng thái job | `200` / `404` |

### 2. SignalR Hub (`File.Api`)

| Hub URL | Phương thức client gọi | Sự kiện máy chủ đẩy |
|---------|------------------------|----------------------|
| `/hubs/job-status` | `WatchJob(jobId)` | `JobStatusChanged(JobStatusMessage)` |

### 3. GraphQL (`File.Api`)

- `POST /graphql`: Truy vấn chọn lọc trường (`files`, `file`, `jobs`, `job`, `summary`).
- `GET /graphql`: Giao diện Nitro GraphQL IDE.

### 4. gRPC nội bộ (`File.GrpcService` ↔ `File.Api`)

- Hợp đồng dùng chung: [file_processing.proto](src/File.GrpcService/Protos/file_processing.proto) (`service FileProcessor`).
- Hai thủ tục RPC Unary:
  - `Ping(PingRequest) returns (PingReply)`: kiểm tra kết nối nội bộ với deadline ngắn và `CancellationToken`.
  - `ProcessFile(ProcessFileRequest) returns (ProcessFileReply)`: xử lý tệp gốc tại `{Storage:RootPath}/uploads`, ghi kết quả vào `{Storage:RootPath}/results` (ví dụ nén `.zip` kèm `manifest.txt`).
- `File.Api` cấu hình địa chỉ gRPC qua `Grpc:FileProcessorUrl` và thời hạn `Grpc:DeadlineSeconds` trong `appsettings.json` (không gắn cứng URL trong mã nguồn), bắt `RpcException` để chuyển trạng thái Job sang `Failed` nếu dịch vụ gRPC gặp sự cố hoặc quá hạn.

### Trạng thái & Loại xử lý

- **JobType:** `Thumbnail`, `ConvertFormat`, `Compress`
- **Status:** `Pending` → `Processing` → `Completed` / `Failed`

---

## Hướng dẫn chạy

### Yêu cầu
- [.NET 9 SDK](https://dotnet.microsoft.com/download)

### Chạy hệ thống (3 terminal)

**Terminal 1 — Khởi động dịch vụ gRPC nội bộ (`File.GrpcService`):**

```bash
dotnet run --project src/File.GrpcService --urls http://localhost:5001
```

**Terminal 2 — Khởi động API hướng máy khách (`File.Api`):**

```bash
dotnet run --project src/File.Api --urls http://localhost:5000
```

**Terminal 3 — Chạy Client demo 13 bước:**

```bash
dotnet run --project src/File.Client -- http://localhost:5000
```

Kết quả mong đợi ở client:

```
✓ API sẵn sàng: {"healthy":true,"grpc":{"connected":true,"service":"File.GrpcService","status":"running"}}
✓ Đã kết nối SignalR...
✓ Job đã tạo:  Status = Pending  ← trạng thái ban đầu (REST)
◉ [SignalR] Job <id> → Processing
◉ [SignalR] Job <id> → Completed
✓ Trạng thái REST xác nhận: Completed (ResultFileName = demo_image.zip)
✓ Tải thành công (HTTP 200): demo_image.zip (... bytes)
✔ Demo Buổi 5 hoàn tất — REST + SignalR + GraphQL + gRPC nội bộ hoạt động đúng chuẩn.
```

> **Kiểm thử kịch bản lỗi gRPC:** Thử dừng `File.GrpcService` ở Terminal 1 rồi chạy lại `File.Client`. Khi đó `/health` báo `grpc.connected = false` (`Unavailable` hoặc `DeadlineExceeded`) và job được đẩy sang `Failed` qua SignalR với thông điệp `gRPC [Unavailable]: ...`.
