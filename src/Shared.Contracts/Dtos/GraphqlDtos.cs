using System.Text.Json;

namespace Shared.Contracts.Dtos;

/// <summary>
/// Yêu cầu truy vấn GraphQL gửi tới POST /graphql (Buổi 4).
/// </summary>
public sealed record GraphqlRequest(
    string Query,
    Dictionary<string, object?>? Variables = null);

/// <summary>
/// Mô tả một lỗi trong phản hồi GraphQL.
/// </summary>
public sealed record GraphqlErrorItem(string Message);

/// <summary>
/// Phản hồi chuẩn GraphQL gồm phần data (JsonElement linh hoạt theo trường được chọn)
/// và danh sách errors nếu truy vấn không hợp lệ.
/// </summary>
public sealed record GraphqlResponse(
    JsonElement?            Data,
    List<GraphqlErrorItem>? Errors);

/// <summary>
/// Dữ liệu tổng hợp nhanh toàn hệ thống — phục vụ màn hình Dashboard qua GraphQL.
/// </summary>
public sealed record SystemSummaryDto(
    int TotalFiles,
    int TotalJobs,
    int PendingCount,
    int ProcessingCount,
    int CompletedCount,
    int FailedCount);
