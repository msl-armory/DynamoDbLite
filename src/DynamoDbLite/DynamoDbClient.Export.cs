using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.SqliteStores;
using DynamoDbLite.SqliteStores.Models;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography;
using System.Text.Json;

namespace DynamoDbLite;

public sealed partial class DynamoDbClient
{
    /// <inheritdoc/>
    public async Task<ExportTableToPointInTimeResponse> ExportTableToPointInTimeAsync(
        ExportTableToPointInTimeRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.RequiredName(request.TableArn, "tableArn");

        var tableName = SqliteStore.ExtractTableNameFromArn(request.TableArn);

        var unsupportedFormat = request.ExportFormat is not null && request.ExportFormat != ExportFormat.DYNAMODB_JSON;
        if (unsupportedFormat || request.S3Bucket is null)
        {
            // Preserve the missing-table error's precedence for invalid starts.
            if (!await store.TableExistsAsync(tableName, cancellationToken))
                throw Validation.TableNotFound(tableName);
            if (unsupportedFormat)
                throw Validation.Error("Only DYNAMODB_JSON export format is supported");
        }

        var s3Bucket = request.S3Bucket ?? throw Validation.Error("S3Bucket is required");
        var s3Prefix = request.S3Prefix ?? string.Empty;
        var format = "DYNAMODB_JSON";
        var requestHash = string.IsNullOrEmpty(request.ClientToken)
            ? string.Empty
            : HashExportRequest(request, format, s3Bucket, s3Prefix);
        var start = await store.StartExportAsync(ExportHelper.GenerateExportArn(tableName),
            tableName, format, s3Bucket, s3Prefix, request.ClientToken, requestHash, cancellationToken);

        // Real DynamoDB completes the export server-side after responding, so the response always
        // reports IN_PROGRESS and the caller polls DescribeExport for the terminal status. There is
        // no server here, so the work runs inline and the record is already terminal by the time
        // the caller can poll. The reported status stays IN_PROGRESS for parity with the API shape.
        if (!start.IsReplay)
            await ExecuteExportAsync(start.Arn, tableName, s3Bucket, s3Prefix, format, start.StartTime);

        return new ExportTableToPointInTimeResponse
        {
            ExportDescription = new ExportDescription
            {
                ExportArn = start.Arn,
                ExportStatus = ExportStatus.IN_PROGRESS,
                TableArn = request.TableArn,
                ExportFormat = ExportFormat.DYNAMODB_JSON,
                S3Bucket = s3Bucket,
                S3Prefix = s3Prefix,
                StartTime = Timestamp.Parse(start.StartTime)
            },
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    private static string HashExportRequest(ExportTableToPointInTimeRequest request, string format, string bucket, string prefix)
    {
        var filter = request.FilterSpecification;
        using var filterValues = filter?.ExpressionAttributeValues is { Count: > 0 } values
            ? JsonDocument.Parse(AttributeValueSerializer.Serialize(values))
            : null;
        return HashTransferRequest(new
        {
            request.TableArn,
            Format = format,
            Bucket = bucket,
            Prefix = prefix,
            request.ExportTime,
            Type = request.ExportType?.Value ?? "FULL_EXPORT",
            Filter = filter is null ? null : new
            {
                filter.KeyConditionExpression,
                filter.FilterExpression,
                filter.ProjectionExpression,
                filter.ExpressionAttributeNames,
                Values = filterValues?.RootElement
            },
            request.IncrementalExportSpecification,
            request.S3BucketOwner,
            Encryption = request.S3SseAlgorithm?.Value,
            request.S3SseKmsKeyId
        });
    }

    private static string HashTransferRequest<T>(T parameters)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using var writer = new Utf8JsonWriter(buffer);
        WriteOrderedTransferJson(writer, JsonSerializer.SerializeToElement(parameters));
        writer.Flush();
        return Convert.ToHexString(SHA256.HashData(buffer.WrittenSpan));
    }

    // Property order in a request map is not significant. Keep array order unless the request
    // projection explicitly orders that collection by its identifying key.
    private static void WriteOrderedTransferJson(Utf8JsonWriter writer, JsonElement value)
    {
        if (value.ValueKind == JsonValueKind.Object)
        {
            writer.WriteStartObject();
            using var properties = value.EnumerateObject();
            foreach (var property in properties.OrderBy(static property => property.Name, StringComparer.Ordinal))
            {
                writer.WritePropertyName(property.Name);
                WriteOrderedTransferJson(writer, property.Value);
            }

            writer.WriteEndObject();
        }
        else if (value.ValueKind == JsonValueKind.Array)
        {
            writer.WriteStartArray();
            using var elements = value.EnumerateArray();
            foreach (var element in elements)
                WriteOrderedTransferJson(writer, element);
            writer.WriteEndArray();
        }
        else
        {
            value.WriteTo(writer);
        }
    }

    [SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "Export failures are reported through the export record's FAILED status, matching the API contract, rather than thrown")]
    private async Task ExecuteExportAsync(
        string exportArn, string tableName, string s3Bucket, string s3Prefix, string format, string startTime)
    {
        try
        {
            var items = await store.GetAllItemsAsync(tableName);
            var exportId = ExportHelper.ExtractExportId(exportArn);
            var exportDir = ExportHelper.GetExportDirectory(s3Bucket, s3Prefix, exportId);
            var dataDir = Path.Combine(exportDir, "data");

            _ = Directory.CreateDirectory(exportDir);

            var (itemCount, billedSize) = await ExportHelper.WriteDataFilesAsync(dataDir, items);
            var endTime = Timestamp.Now();

            await ExportHelper.WriteManifestAsync(
                exportDir, exportArn, tableName, itemCount, billedSize, startTime, endTime, format);

            var manifestPath = Path.Combine(exportDir, "manifest-summary.json");
            await store.UpdateExportStatusAsync(
                exportArn, "COMPLETED", endTime, manifestPath, itemCount, billedSize, null, null);
        }
        catch (Exception ex)
        {
            LogExportFailed(ex, exportArn);
            try
            {
                var endTime = Timestamp.Now();
                await store.UpdateExportStatusAsync(
                    exportArn, "FAILED", endTime, null, null, null, "INTERNAL_ERROR", ex.Message);
            }
            catch (Exception writeEx)
            {
                LogExportStatusWriteFailed(writeEx, exportArn, ex.Message);
            }
        }
    }

    /// <inheritdoc/>
    public async Task<DescribeExportResponse> DescribeExportAsync(
        DescribeExportRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.RequiredName(request.ExportArn, "exportArn");

        var row = await store.GetExportRecordAsync(request.ExportArn, cancellationToken)
            ?? throw new ResourceNotFoundException($"Export not found: {request.ExportArn}");

        return new DescribeExportResponse
        {
            ExportDescription = ToExportDescription(row),
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    /// <inheritdoc/>
    public async Task<ListExportsResponse> ListExportsAsync(
        ListExportsRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);

        var rows = await store.ListExportRecordsAsync(
            request.TableArn, request.MaxResults, request.NextToken, cancellationToken);

        // The store fetches one row beyond MaxResults. Its presence is what proves another page
        // exists, so the token is emitted only then: a page that exactly fills the request and
        // exhausts the listing ends it, rather than handing back a token that yields nothing.
        var hasMore = request.MaxResults is not null && rows.Count > request.MaxResults;
        if (hasMore)
            rows.RemoveAt(rows.Count - 1);

        var summaries = rows.Select(static r => new ExportSummary
        {
            ExportArn = r.ExportArn,
            ExportStatus = r.Status
        }).ToList();

        var nextToken = hasMore ? rows[^1].ExportArn : null;

        return new ListExportsResponse
        {
            ExportSummaries = summaries,
            NextToken = nextToken,
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    private static ExportDescription ToExportDescription(ExportRow row) =>
        new()
        {
            ExportArn = row.ExportArn,
            ExportStatus = row.Status,
            TableArn = SqliteStore.TableArn(row.TableName),
            ExportFormat = row.ExportFormat,
            S3Bucket = row.S3Bucket,
            S3Prefix = row.S3Prefix,
            ExportManifest = row.ExportManifest,
            ItemCount = row.ItemCount ?? 0,
            BilledSizeBytes = row.BilledSize ?? 0,
            StartTime = Timestamp.Parse(row.StartTime),
            EndTime = Timestamp.ParseOptional(row.EndTime),
            FailureCode = row.FailureCode,
            FailureMessage = row.FailureMessage,
            ClientToken = row.ClientToken
        };
}
