using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using DynamoDbLite.SqliteStores;
using DynamoDbLite.SqliteStores.Models;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;

namespace DynamoDbLite;

public sealed partial class DynamoDbClient
{
    /// <inheritdoc/>
    public async Task<ImportTableResponse> ImportTableAsync(
        ImportTableRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.Required(request.S3BucketSource, "s3BucketSource");
        _ = Validation.Required(request.TableCreationParameters, "tableCreationParameters");
        var tableName = Validation.TableName(request.TableCreationParameters.TableName);
        var compression = ValidateInputCompressionType(request.InputCompressionType);

        if (request.InputFormat is not null
            && request.InputFormat != InputFormat.DYNAMODB_JSON)
            throw Validation.Error("Only DYNAMODB_JSON import format is supported");

        var s3Bucket = request.S3BucketSource.S3Bucket
            ?? throw Validation.Error("S3BucketSource.S3Bucket is required");

        // Real DynamoDB validates the whole request, table creation parameters included, before
        // it looks at table state or records the import, so an invalid request is rejected with
        // its validation error even when the table exists, and leaves no import record behind.
        var tableParams = request.TableCreationParameters;
        var createTableRequest = new CreateTableRequest
        {
            TableName = tableParams.TableName,
            KeySchema = tableParams.KeySchema,
            AttributeDefinitions = tableParams.AttributeDefinitions,
            BillingMode = tableParams.BillingMode,
            ProvisionedThroughput = tableParams.ProvisionedThroughput,
            GlobalSecondaryIndexes = tableParams.GlobalSecondaryIndexes,
        };
        var (gsiDefinitions, _) = ValidateTableDefinition(createTableRequest);

        var s3KeyPrefix = request.S3BucketSource.S3KeyPrefix ?? string.Empty;
        var format = "DYNAMODB_JSON";
        var throughput = IsOnDemand(tableParams.BillingMode) ? null : tableParams.ProvisionedThroughput;
        var requestHash = string.IsNullOrEmpty(request.ClientToken) ? string.Empty : HashTransferRequest(new
        {
            Bucket = s3Bucket,
            Prefix = s3KeyPrefix,
            request.S3BucketSource.S3BucketOwner,
            Format = format,
            Compression = compression,
            request.InputFormatOptions,
            TableName = tableName,
            BillingMode = tableParams.BillingMode?.Value ?? "PROVISIONED",
            KeySchema = OrderedImportKeys(tableParams.KeySchema),
            Attributes = tableParams.AttributeDefinitions
                .OrderBy(static definition => definition.AttributeName, StringComparer.Ordinal)
                .Select(static definition => new { definition.AttributeName, AttributeType = definition.AttributeType.Value }),
            Indexes = (tableParams.GlobalSecondaryIndexes ?? []).OrderBy(static index => index.IndexName, StringComparer.Ordinal)
                .Select(static index => new
                {
                    index.IndexName,
                    Keys = OrderedImportKeys(index.KeySchema),
                    Projection = index.Projection?.ProjectionType?.Value ?? "ALL",
                    Attributes = (index.Projection?.NonKeyAttributes ?? []).Order(StringComparer.Ordinal),
                    index.ProvisionedThroughput,
                    index.OnDemandThroughput,
                    index.WarmThroughput
                }),
            tableParams.ProvisionedThroughput,
            tableParams.OnDemandThroughput,
            tableParams.SSESpecification,
            tableParams.VectorIndexes
        });
        var start = await store.StartImportAsync(ExportHelper.GenerateImportArn(tableName),
            tableName, format, compression, s3Bucket, s3KeyPrefix, tableParams,
            gsiDefinitions, throughput, request.ClientToken, requestHash, cancellationToken);

        // Real DynamoDB completes the import server-side after responding, so the response always
        // reports IN_PROGRESS and the caller polls DescribeImport for the terminal status. There is
        // no server here, so the work runs inline and the record is already terminal by the time
        // the caller can poll. The reported status stays IN_PROGRESS for parity with the API shape.
        if (!start.IsReplay)
            await ExecuteImportAsync(start.Arn, tableParams, s3Bucket, s3KeyPrefix, compression);

        return new ImportTableResponse
        {
            ImportTableDescription = new ImportTableDescription
            {
                ImportArn = start.Arn,
                ImportStatus = ImportStatus.IN_PROGRESS,
                TableArn = SqliteStore.TableArn(tableName),
                S3BucketSource = request.S3BucketSource,
                InputFormat = InputFormat.DYNAMODB_JSON,
                InputCompressionType = compression,
                TableCreationParameters = request.TableCreationParameters,
                StartTime = Timestamp.Parse(start.StartTime)
            },
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    private static IOrderedEnumerable<KeySchemaElement> OrderedImportKeys(IEnumerable<KeySchemaElement> keys) =>
        keys.OrderBy(static key => key.KeyType.Value, StringComparer.Ordinal)
            .ThenBy(static key => key.AttributeName, StringComparer.Ordinal);

    private const string ItemValidationMessage =
        "Some of the items failed validation checks and were not imported. Please check CloudWatch error logs for more details.";

    // Real DynamoDB skips and counts an item that fails validation and imports the rest, then ends
    // FAILED with ItemValidationError; the table and the items it imported are kept. A data file
    // that cannot be read stops that file only ("we may skip processing the remaining portion of
    // the object"): it counts as one failed item, so the import still ends FAILED, and the next
    // file is imported. Each skip is logged, in place of the CloudWatch error log.
    [SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "Import failures are reported through the import record's FAILED status, matching the API contract, rather than thrown")]
    private async Task ExecuteImportAsync(
        string importArn, TableCreationParameters tableParams,
        string s3Bucket, string s3KeyPrefix, string compression)
    {
        long importedCount = 0;
        long processedCount = 0;
        long processedBytes = 0;
        long errorCount = 0;
        string? fileFailure = null;

        try
        {
            var basePath = string.IsNullOrEmpty(s3KeyPrefix)
                ? s3Bucket
                : Path.Combine(s3Bucket, s3KeyPrefix);

            // Real DynamoDB fails an import only when the source location itself is missing
            // or inaccessible (FailureCode S3NoSuchBucket) — a valid export that happens to
            // contain zero items imports successfully with 0 items. DynamoDbLite reuses the
            // S3Bucket field as a local path, so the analog of "the source doesn't exist" is
            // the absence of an AWSDynamoDB export directory at the path. A present export
            // with no data files (an empty-table export) is left to import as 0 items.
            if (!Directory.Exists(Path.Combine(basePath, "AWSDynamoDB")))
            {
                var failTime = Timestamp.Now();
                await store.UpdateImportStatusAsync(
                    importArn, "FAILED", failTime, null, null, null, null,
                    "S3NoSuchBucket", "The specified S3 location does not exist");
                return;
            }

            foreach (var filePath in ExportHelper.FindDataFiles(basePath))
            {
                var fileName = Path.GetFileName(filePath);

                if (ImportDataFile.ExplainCompressionMismatch(filePath, compression) is { } mismatch)
                {
                    SkipFile(null, fileName, mismatch);
                    continue;
                }

                using var reader = ImportDataFile.OpenReader(filePath, compression);
                var lineNumber = 0;
                while (true)
                {
                    string? line;
                    try
                    {
                        line = await reader.ReadLineAsync();
                    }
                    catch (Exception ex) when (ImportDataFile.ExplainReadFailure(fileName, compression, ex) is { } failure)
                    {
                        SkipFile(ex, fileName, failure);
                        break;
                    }

                    if (line is null)
                        break;

                    lineNumber++;
                    if (string.IsNullOrWhiteSpace(line))
                        continue;

                    processedCount++;

                    // An item is skipped when its line does not parse, or when PutItem rejects it
                    // for breaking an item rule such as a missing or mistyped key. A missing table,
                    // or any other failure, is not the item's fault and fails the import.
                    try
                    {
                        _ = await PutItemAsync(new PutItemRequest
                        {
                            TableName = tableParams.TableName,
                            Item = ParseImportItem(line)
                        });
                    }
                    catch (Exception ex) when (Validation.IsError(ex))
                    {
                        errorCount++;
                        LogImportItemSkipped(ex, importArn, lineNumber, fileName);
                        continue;
                    }

                    importedCount++;
                }

                // Real DynamoDB reports the size of the source data it processed, uncompressed:
                // its documented example counts every byte of a one-item CSV object, header and
                // newline included, and import is billed on that uncompressed size. The reader's
                // base stream counts the decompressed bytes read.
                processedBytes += reader.BaseStream.Position;
            }

            // A file failure is appended so the message names the file and the compression.
            var (status, failureCode, failureMessage) = errorCount == 0
                ? ("COMPLETED", null, null)
                : ("FAILED", "ItemValidationError", fileFailure is null ? ItemValidationMessage : $"{ItemValidationMessage} {fileFailure}");
            await store.UpdateImportStatusAsync(
                importArn, status, Timestamp.Now(),
                importedCount, processedCount, processedBytes, errorCount, failureCode, failureMessage);
        }
        catch (Exception ex)
        {
            LogImportFailed(ex, importArn);
            try
            {
                var endTime = Timestamp.Now();
                await store.UpdateImportStatusAsync(
                    importArn, "FAILED", endTime,
                    importedCount, processedCount, processedBytes, errorCount, "INTERNAL_ERROR", ex.Message);
            }
            catch (Exception writeEx)
            {
                LogImportStatusWriteFailed(writeEx, importArn, ex.Message);
            }
        }

        void SkipFile(Exception? ex, string fileName, string failure)
        {
            processedCount++;
            errorCount++;
            fileFailure ??= failure;
            LogImportFileSkipped(ex, importArn, fileName, failure);
        }
    }

    // Reads one export line, {"Item":{...}}, as an item. A line that is not JSON, not an object,
    // has no Item, or holds a malformed or repeated attribute is rejected as PutItem would reject it.
    private static Dictionary<string, AttributeValue> ParseImportItem(string line)
    {
        try
        {
            using var doc = JsonDocument.Parse(line);
            return AttributeValueSerializer.Deserialize(doc.RootElement.GetProperty("Item").GetRawText());
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or KeyNotFoundException
            or ArgumentException or FormatException or NotSupportedException)
        {
            throw Validation.Error(ex.Message, ex);
        }
    }

    // Real DynamoDB rejects a value outside the InputCompressionType enum at request validation,
    // before any import record exists. Unset means NONE.
    private static string ValidateInputCompressionType(InputCompressionType? compressionType)
    {
        var compression = compressionType?.Value ?? ImportDataFile.None;
        return ImportDataFile.Supported.Contains(compression)
            ? compression
            : throw Validation.Error(
                $"1 validation error detected: Value '{compression}' at 'inputCompressionType' failed to satisfy constraint: Member must satisfy enum value set: [{string.Join(", ", ImportDataFile.Supported)}]");
    }

    /// <inheritdoc/>
    public async Task<DescribeImportResponse> DescribeImportAsync(
        DescribeImportRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);
        _ = Validation.RequiredName(request.ImportArn, "importArn");

        var row = await store.GetImportRecordAsync(request.ImportArn, cancellationToken)
            ?? throw new ResourceNotFoundException($"Import not found: {request.ImportArn}");

        return new DescribeImportResponse
        {
            ImportTableDescription = ToImportDescription(row),
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    /// <inheritdoc/>
    public async Task<ListImportsResponse> ListImportsAsync(
        ListImportsRequest request,
        CancellationToken cancellationToken = default)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(request);

        var rows = await store.ListImportRecordsAsync(
            request.TableArn, request.PageSize, request.NextToken, cancellationToken);

        // The store fetches one row beyond PageSize. Its presence is what proves another page
        // exists, so the token is emitted only then: a page that exactly fills the request and
        // exhausts the listing ends it, rather than handing back a token that yields nothing.
        var hasMore = request.PageSize is not null && rows.Count > request.PageSize;
        if (hasMore)
            rows.RemoveAt(rows.Count - 1);

        var summaries = rows.Select(static r => new ImportSummary
        {
            ImportArn = r.ImportArn,
            ImportStatus = r.Status,
            TableArn = SqliteStore.TableArn(r.TableName),
            S3BucketSource = new S3BucketSource { S3Bucket = r.S3Bucket, S3KeyPrefix = r.S3KeyPrefix },
            InputFormat = r.InputFormat,
            StartTime = Timestamp.Parse(r.StartTime),
            EndTime = Timestamp.ParseOptional(r.EndTime)
        }).ToList();

        var nextToken = hasMore ? rows[^1].ImportArn : null;

        return new ListImportsResponse
        {
            ImportSummaryList = summaries,
            NextToken = nextToken,
            HttpStatusCode = System.Net.HttpStatusCode.OK
        };
    }

    private static ImportTableDescription ToImportDescription(ImportRow row)
    {
        var tableCreation = DeserializeTableCreationParameters(row.TableCreationJson);
        return new ImportTableDescription
        {
            ImportArn = row.ImportArn,
            ImportStatus = row.Status,
            TableArn = SqliteStore.TableArn(row.TableName),
            S3BucketSource = new S3BucketSource { S3Bucket = row.S3Bucket, S3KeyPrefix = row.S3KeyPrefix },
            InputFormat = row.InputFormat,
            InputCompressionType = row.InputCompression,
            TableCreationParameters = tableCreation,
            ImportedItemCount = row.ImportedCount ?? 0,
            ProcessedItemCount = row.ProcessedCount ?? 0,
            ProcessedSizeBytes = row.ProcessedBytes ?? 0,
            ErrorCount = row.ErrorCount ?? 0,
            StartTime = Timestamp.Parse(row.StartTime),
            EndTime = Timestamp.ParseOptional(row.EndTime),
            FailureCode = row.FailureCode,
            FailureMessage = row.FailureMessage,
            ClientToken = row.ClientToken
        };
    }

    private static TableCreationParameters DeserializeTableCreationParameters(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        using var ksArr = root.GetProperty("KeySchema").EnumerateArray();
        List<KeySchemaElement> keySchema =
        [
            .. ksArr.Select(k => new KeySchemaElement
            {
                AttributeName = k.GetProperty("AttributeName").GetString()!,
                KeyType = k.GetProperty("KeyType").GetString()!
            })
        ];

        using var adArr = root.GetProperty("AttributeDefinitions").EnumerateArray();
        List<AttributeDefinition> attrDefs =
        [
            .. adArr.Select(a => new AttributeDefinition
            {
                AttributeName = a.GetProperty("AttributeName").GetString()!,
                AttributeType = a.GetProperty("AttributeType").GetString()!
            })
        ];

        var throughput = root.TryGetProperty("ProvisionedThroughput", out var pt) && pt.ValueKind != JsonValueKind.Null
            ? DeserializeProvisionedThroughput(pt)
            : null;

        var gsis = root.TryGetProperty("GlobalSecondaryIndexes", out var gsiArray) && gsiArray.ValueKind == JsonValueKind.Array
            ? DeserializeGlobalSecondaryIndexes(gsiArray)
            : null;

        return new TableCreationParameters
        {
            TableName = root.GetProperty("TableName").GetString()!,
            KeySchema = keySchema,
            AttributeDefinitions = attrDefs,
            ProvisionedThroughput = throughput,
            GlobalSecondaryIndexes = gsis
        };
    }

    private static Amazon.DynamoDBv2.Model.ProvisionedThroughput DeserializeProvisionedThroughput(JsonElement element) =>
        new()
        {
            ReadCapacityUnits = SqliteStore.CapacityUnits(element, "ReadCapacityUnits"),
            WriteCapacityUnits = SqliteStore.CapacityUnits(element, "WriteCapacityUnits")
        };

    private static List<GlobalSecondaryIndex> DeserializeGlobalSecondaryIndexes(JsonElement array)
    {
        using var arr = array.EnumerateArray();
        return
        [
            .. arr.Select(g =>
            {
                using var ks = g.GetProperty("KeySchema").EnumerateArray();
                return new GlobalSecondaryIndex
                {
                    IndexName = g.GetProperty("IndexName").GetString()!,
                    KeySchema =
                    [
                        .. ks.Select(gk => new KeySchemaElement
                        {
                            AttributeName = gk.GetProperty("AttributeName").GetString()!,
                            KeyType = gk.GetProperty("KeyType").GetString()!
                        })
                    ],
                    Projection = DeserializeProjection(g)
                };
            })
        ];
    }

    private static Amazon.DynamoDBv2.Model.Projection DeserializeProjection(JsonElement gsiElement)
    {
        if (!gsiElement.TryGetProperty("Projection", out var proj) || proj.ValueKind == JsonValueKind.Null)
            return new Amazon.DynamoDBv2.Model.Projection { ProjectionType = ProjectionType.ALL };

        var projection = new Amazon.DynamoDBv2.Model.Projection();
        if (proj.TryGetProperty("ProjectionType", out var projType) && projType.ValueKind != JsonValueKind.Null)
            projection.ProjectionType = projType.GetString()!;
        if (proj.TryGetProperty("NonKeyAttributes", out var nka) && nka.ValueKind == JsonValueKind.Array)
        {
            using var nkaArr = nka.EnumerateArray();
            projection.NonKeyAttributes = [.. nkaArr.Select(a => a.GetString()!)];
        }

        return projection;
    }
}
