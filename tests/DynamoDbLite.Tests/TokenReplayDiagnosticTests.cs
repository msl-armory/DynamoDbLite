using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Microsoft.Data.Sqlite;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;

namespace DynamoDbLite.Tests;

public sealed class TokenReplayDiagnosticTests(ITestOutputHelper output) : IDisposable
{
    private const string TableA = "FixtureOrdersA";
    private const string TableB = "FixtureOrdersB";
    private const string SourceTable = "FixtureSource";
    private const string SourceArn = "arn:aws:dynamodb:local:000000000000:table/" + SourceTable;
    private const string OrderId = "0007";
    private const string PrimaryPrefix = "primary";
    private const string OtherPrefix = "other";
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("v230-token-replay-");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Import_MatchingReplay_UsesOriginalOperation()
    {
        using var client = CreateClient();
        await SeedImportAsync(PrimaryPrefix, "60");
        var first = await StartImportAsync(client, TableA, PrimaryPrefix, "import-1");
        await AssertImportedAsync(client, first.ImportArn, TableA);
        await SeedImportAsync(PrimaryPrefix, "61");

        ImportTableDescription? replay = null;
        var error = await Record.ExceptionAsync(async () =>
            replay = await StartImportAsync(client, TableA, PrimaryPrefix, "import-1"));
        var operations = await CountImportsAsync(client);
        var amount = await TableAmountAsync(client, TableA);
        output.WriteLine($"first={first.ImportArn} replay={replay?.ImportArn} error={error?.GetType().Name} imports={operations} amount={amount}");

        Assert.Null(error);
        Assert.NotNull(replay);
        Assert.Equal(first.ImportArn, replay.ImportArn);
        Assert.Equal(first.StartTime, replay.StartTime);
        Assert.Equal(1, operations);
        Assert.Equal("60", amount);
    }

    [Theory]
    [InlineData(TableA, OtherPrefix)]
    [InlineData(TableB, PrimaryPrefix)]
    public async Task Import_ValidChangedRequest_RejectsTokenReuse(string table, string prefix)
    {
        using var client = CreateClient();
        await SeedImportAsync(PrimaryPrefix, "60");
        await SeedImportAsync(OtherPrefix, "60");
        var first = await StartImportAsync(client, TableA, PrimaryPrefix, "import-1");
        await AssertImportedAsync(client, first.ImportArn, TableA);

        ImportTableDescription? replay = null;
        var error = await Record.ExceptionAsync(async () =>
            replay = await StartImportAsync(client, table, prefix, "import-1"));
        var operations = await CountImportsAsync(client);
        var tables = (await client.ListTablesAsync(new ListTablesRequest(), Ct)).TableNames;
        output.WriteLine($"table={table} prefix={prefix} replay={replay?.ImportArn} error={error?.GetType().Name} imports={operations} tables={string.Join(',', tables)}");

        _ = Assert.IsType<IdempotentParameterMismatchException>(error);
        Assert.Equal(1, operations);
        Assert.Equal(TableA, Assert.Single(tables));
        Assert.Equal("60", await TableAmountAsync(client, TableA));
    }

    [Fact]
    public async Task Import_DifferentToken_CreatesIndependentOperation()
    {
        using var client = CreateClient();
        await SeedImportAsync(PrimaryPrefix, "60");
        var first = await StartImportAsync(client, TableA, PrimaryPrefix, "import-1");
        var second = await StartImportAsync(client, TableB, PrimaryPrefix, "import-2");

        Assert.NotEqual(first.ImportArn, second.ImportArn);
        Assert.Equal(2, await CountImportsAsync(client));
        await AssertImportedAsync(client, first.ImportArn, TableA);
        await AssertImportedAsync(client, second.ImportArn, TableB);
    }

    [Fact]
    public async Task Export_MatchingReplay_UsesOriginalOperationAndFiles()
    {
        using var client = CreateClient();
        await SeedExportAsync(client);
        var first = await StartExportAsync(client, PrimaryPrefix, "export-1");
        var before = await ReadExportAsync(client, first.ExportArn);
        Assert.Equal("60", before.Amount);
        await PutAmountAsync(client, "61");

        ExportDescription? replay = null;
        var error = await Record.ExceptionAsync(async () =>
            replay = await StartExportAsync(client, PrimaryPrefix, "export-1"));
        var after = await ReadExportAsync(client, first.ExportArn);
        var replayAmount = replay is null ? null : (await ReadExportAsync(client, replay.ExportArn)).Amount;
        var operations = await CountExportsAsync(client);
        var manifests = CountManifests();
        output.WriteLine($"first={first.ExportArn} replay={replay?.ExportArn} error={error?.GetType().Name} exports={operations} manifests={manifests} originalAmount={after.Amount} replayAmount={replayAmount} originalBytesMatch={before == after}");

        Assert.Null(error);
        Assert.NotNull(replay);
        Assert.Equal(first.ExportArn, replay.ExportArn);
        Assert.Equal(first.StartTime, replay.StartTime);
        Assert.Equal(1, operations);
        Assert.Equal(1, manifests);
        Assert.Equal(before, after);
    }

    [Fact]
    public async Task Export_ValidChangedPrefix_RejectsTokenBeforeWriting()
    {
        using var client = CreateClient();
        await SeedExportAsync(client);
        var first = await StartExportAsync(client, PrimaryPrefix, "export-1");
        var before = await ReadExportAsync(client, first.ExportArn);
        await PutAmountAsync(client, "61");

        ExportDescription? replay = null;
        var error = await Record.ExceptionAsync(async () =>
            replay = await StartExportAsync(client, OtherPrefix, "export-1"));
        var operations = await CountExportsAsync(client);
        var manifests = CountManifests();
        var changedPrefixExists = Directory.Exists(Path.Combine(root.FullName, OtherPrefix));
        output.WriteLine($"replay={replay?.ExportArn} error={error?.GetType().Name} exports={operations} manifests={manifests} changedPrefixExists={changedPrefixExists}");

        _ = Assert.IsType<ExportConflictException>(error);
        Assert.Equal(1, operations);
        Assert.Equal(1, manifests);
        Assert.False(changedPrefixExists);
        Assert.Equal(before, await ReadExportAsync(client, first.ExportArn));
    }

    [Fact]
    public async Task Export_DifferentToken_CreatesIndependentOperationAndFiles()
    {
        using var client = CreateClient();
        await SeedExportAsync(client);
        var first = await StartExportAsync(client, PrimaryPrefix, "export-1");
        await PutAmountAsync(client, "61");
        var second = await StartExportAsync(client, OtherPrefix, "export-2");

        Assert.NotEqual(first.ExportArn, second.ExportArn);
        Assert.Equal(2, await CountExportsAsync(client));
        Assert.Equal(2, CountManifests());
        Assert.Equal("60", (await ReadExportAsync(client, first.ExportArn)).Amount);
        Assert.Equal("61", (await ReadExportAsync(client, second.ExportArn)).Amount);
    }

    [Fact]
    public async Task Export_EquivalentRequestMapsWithBinaryValues_ReplayWithoutSerializationErrors()
    {
        using var client = CreateClient();
        using var original = new MemoryStream([1, 2, 3]);
        using var replayed = new MemoryStream([1, 2, 3]);
        using var changed = new MemoryStream([1, 2, 4]);
        await SeedExportAsync(client);
        var request = new ExportTableToPointInTimeRequest
        {
            TableArn = SourceArn,
            S3Bucket = root.FullName,
            S3Prefix = PrimaryPrefix,
            ClientToken = "filter-token",
            FilterSpecification = new()
            {
                ExpressionAttributeNames = new() { ["#pk"] = "PK", ["#value"] = "value" },
                ExpressionAttributeValues = new() { [":binary"] = new() { B = original } }
            }
        };
        var first = await client.ExportTableToPointInTimeAsync(request, Ct);
        request.FilterSpecification.ExpressionAttributeNames = new() { ["#value"] = "value", ["#pk"] = "PK" };
        request.FilterSpecification.ExpressionAttributeValues[":binary"] = new() { B = replayed };
        var replay = await client.ExportTableToPointInTimeAsync(request, Ct);
        Assert.Equal(first.ExportDescription.ExportArn, replay.ExportDescription.ExportArn);

        request.FilterSpecification.ExpressionAttributeValues[":binary"] = new() { B = changed };
        _ = await Assert.ThrowsAsync<ExportConflictException>(() => client.ExportTableToPointInTimeAsync(request, Ct));
        Assert.Equal(1, CountManifests());
        Assert.Equal(1, await CountExportsAsync(client));
    }

    [Fact]
    public async Task Import_ChangedTableKeyType_ConflictsWithoutReplacingExistingRows()
    {
        using var client = CreateClient();
        await SeedImportAsync(PrimaryPrefix, "60");
        var request = ImportRequest(TableA, PrimaryPrefix, "import-1");
        var first = await client.ImportTableAsync(request, Ct);
        request.TableCreationParameters.AttributeDefinitions =
            [new AttributeDefinition { AttributeName = "PK", AttributeType = ScalarAttributeType.N }];

        _ = await Assert.ThrowsAsync<IdempotentParameterMismatchException>(() => client.ImportTableAsync(request, Ct));
        Assert.Equal(1, await CountImportsAsync(client));
        await AssertImportedAsync(client, first.ImportTableDescription.ImportArn, TableA);
    }

    [Fact]
    public async Task SharedStore_ConcurrentMatchingImports_CreateOneTableAndOperation()
    {
        var options = FileOptions();
        await SeedImportAsync(PrimaryPrefix, "60");
        using var gate = new Barrier(2);
        var concurrent = SynchronizeFirstConnections(options, gate);
        using var first = new DynamoDbClient(concurrent);
        using var second = new DynamoDbClient(concurrent);

        var replies = await Task.WhenAll(
            Task.Run(() => StartImportAsync(first, TableA, PrimaryPrefix, "shared-token"), Ct),
            Task.Run(() => StartImportAsync(second, TableA, PrimaryPrefix, "shared-token"), Ct));

        Assert.Equal(replies[0].ImportArn, replies[1].ImportArn);
        Assert.Equal(replies[0].StartTime, replies[1].StartTime);
        Assert.Equal(1, await CountImportsAsync(second));
        Assert.Equal(TableA, Assert.Single((await first.ListTablesAsync(new ListTablesRequest(), Ct)).TableNames));
        await AssertImportedAsync(second, replies[0].ImportArn, TableA);
    }

    [Fact]
    public async Task SharedStore_ConcurrentMatchingExports_WriteOneManifest()
    {
        var options = FileOptions();
        using var observer = new DynamoDbClient(options);
        await SeedExportAsync(observer);
        using var gate = new Barrier(2);
        var concurrent = SynchronizeFirstConnections(options, gate);
        using var first = new DynamoDbClient(concurrent);
        using var second = new DynamoDbClient(concurrent);

        var replies = await Task.WhenAll(
            Task.Run(() => StartExportAsync(first, PrimaryPrefix, "shared-token"), Ct),
            Task.Run(() => StartExportAsync(second, PrimaryPrefix, "shared-token"), Ct));

        Assert.Equal(replies[0].ExportArn, replies[1].ExportArn);
        Assert.Equal(replies[0].StartTime, replies[1].StartTime);
        Assert.Equal(1, await CountExportsAsync(observer));
        Assert.Equal(1, CountManifests());
        Assert.Equal("60", (await ReadExportAsync(observer, replies[0].ExportArn)).Amount);
    }

    [Fact]
    public async Task SharedStore_ConcurrentConflictingImports_RejectOneBeforeCreatingItsTable()
    {
        var options = FileOptions();
        await SeedImportAsync(PrimaryPrefix, "60");
        using var gate = new Barrier(2);
        var concurrent = SynchronizeFirstConnections(options, gate);
        using var first = new DynamoDbClient(concurrent);
        using var second = new DynamoDbClient(concurrent);

        var outcomes = await Task.WhenAll(
            Task.Run(async () => await Record.ExceptionAsync(() => StartImportAsync(first, TableA, PrimaryPrefix, "shared-token")), Ct),
            Task.Run(async () => await Record.ExceptionAsync(() => StartImportAsync(second, TableB, PrimaryPrefix, "shared-token")), Ct));

        _ = Assert.Single(outcomes, static error => error is null);
        _ = Assert.IsType<IdempotentParameterMismatchException>(Assert.Single(outcomes, static error => error is not null));
        var tables = (await second.ListTablesAsync(new ListTablesRequest(), Ct)).TableNames;
        var survivor = Assert.Single(tables);
        Assert.Equal("60", await TableAmountAsync(second, survivor));
        Assert.Equal(1, await CountImportsAsync(second));
    }

    [Fact]
    public async Task SharedStore_ConcurrentConflictingExports_RejectOneBeforeWritingItsFiles()
    {
        var options = FileOptions();
        using var observer = new DynamoDbClient(options);
        await SeedExportAsync(observer);
        using var gate = new Barrier(2);
        var concurrent = SynchronizeFirstConnections(options, gate);
        using var first = new DynamoDbClient(concurrent);
        using var second = new DynamoDbClient(concurrent);

        var outcomes = await Task.WhenAll(
            Task.Run(async () => await Record.ExceptionAsync(() => StartExportAsync(first, PrimaryPrefix, "shared-token")), Ct),
            Task.Run(async () => await Record.ExceptionAsync(() => StartExportAsync(second, OtherPrefix, "shared-token")), Ct));

        _ = Assert.Single(outcomes, static error => error is null);
        _ = Assert.IsType<ExportConflictException>(Assert.Single(outcomes, static error => error is not null));
        Assert.Equal(1, CountManifests());
        Assert.Equal(1, await CountExportsAsync(observer));
        var prefixes = new[] { PrimaryPrefix, OtherPrefix }.Where(prefix => Directory.Exists(Path.Combine(root.FullName, prefix)));
        _ = Assert.Single(prefixes);
    }

    [Fact]
    public async Task Export_UnfinishedTokenExpiresAcrossClientsAndConcurrentRetriesShareOneExport()
    {
        const string token = "interrupted-export";
        var options = FileOptions();
        string originalArn;
        using (var original = new DynamoDbClient(options))
        {
            await SeedExportAsync(original);
            originalArn = (await StartExportAsync(original, PrimaryPrefix, token)).ExportArn;
        }

        await SetTransferStateAsync(options, true, originalArn, "IN_PROGRESS", hoursSinceStart: 7, hoursSinceCompletion: null);
        using var observer = new DynamoDbClient(options);
        Assert.Equal(originalArn, (await StartExportAsync(observer, PrimaryPrefix, token)).ExportArn);
        _ = await Assert.ThrowsAsync<ExportConflictException>(() => StartExportAsync(observer, OtherPrefix, token));
        Assert.Equal(1, CountManifests());
        await PutAmountAsync(observer, "61");
        await SetTransferStateAsync(options, true, originalArn, "IN_PROGRESS", hoursSinceStart: 8, hoursSinceCompletion: null);

        using var gate = new Barrier(2);
        var concurrent = SynchronizeFirstConnections(options, gate);
        using var first = new DynamoDbClient(concurrent);
        using var second = new DynamoDbClient(concurrent);
        var replies = await Task.WhenAll(
            Task.Run(() => StartExportAsync(first, PrimaryPrefix, token), Ct),
            Task.Run(() => StartExportAsync(second, PrimaryPrefix, token), Ct));

        var freshArn = replies[0].ExportArn;
        Assert.NotEqual(originalArn, freshArn);
        Assert.Equal(freshArn, replies[1].ExportArn);
        Assert.Equal(2, await CountExportsAsync(observer));
        Assert.Equal(2, CountManifests());
        Assert.Equal("61", (await ReadExportAsync(observer, freshArn)).Amount);
        var originalDescription = (await observer.DescribeExportAsync(new DescribeExportRequest { ExportArn = originalArn }, Ct)).ExportDescription;
        Assert.Equal(ExportStatus.IN_PROGRESS, originalDescription.ExportStatus);
    }

    [Fact]
    public async Task Import_UnfinishedTokenExpiresAcrossClientsWithoutReplacingExistingTable()
    {
        const string token = "interrupted-import";
        var options = FileOptions();
        await SeedImportAsync(PrimaryPrefix, "60");
        string originalArn;
        using (var original = new DynamoDbClient(options))
            originalArn = (await StartImportAsync(original, TableA, PrimaryPrefix, token)).ImportArn;

        await SetTransferStateAsync(options, false, originalArn, "IN_PROGRESS", hoursSinceStart: 7, hoursSinceCompletion: null);
        using var reopened = new DynamoDbClient(options);
        Assert.Equal(originalArn, (await StartImportAsync(reopened, TableA, PrimaryPrefix, token)).ImportArn);
        _ = await Assert.ThrowsAsync<IdempotentParameterMismatchException>(() => StartImportAsync(reopened, TableB, PrimaryPrefix, token));
        await SeedImportAsync(PrimaryPrefix, "61");
        await SetTransferStateAsync(options, false, originalArn, "IN_PROGRESS", hoursSinceStart: 8, hoursSinceCompletion: null);

        _ = await Assert.ThrowsAsync<ResourceInUseException>(() => StartImportAsync(reopened, TableA, PrimaryPrefix, token));
        Assert.Equal(1, await CountImportsAsync(reopened));
        Assert.Equal("60", await TableAmountAsync(reopened, TableA));

        var fresh = await StartImportAsync(reopened, TableB, PrimaryPrefix, token);
        Assert.NotEqual(originalArn, fresh.ImportArn);
        Assert.Equal(fresh.ImportArn, (await StartImportAsync(reopened, TableB, PrimaryPrefix, token)).ImportArn);
        Assert.Equal(2, await CountImportsAsync(reopened));
        Assert.Equal("60", await TableAmountAsync(reopened, TableA));
        Assert.Equal("61", await TableAmountAsync(reopened, TableB));
        var originalDescription = (await reopened.DescribeImportAsync(new DescribeImportRequest { ImportArn = originalArn }, Ct)).ImportTableDescription;
        Assert.Equal(ImportStatus.IN_PROGRESS, originalDescription.ImportStatus);
    }

    [Theory]
    [InlineData(false, "COMPLETED")]
    [InlineData(true, "COMPLETED")]
    [InlineData(false, "FAILED")]
    [InlineData(true, "FAILED")]
    public async Task Expiry_UsesCompletionTimeAndPermitsTokenReuse(bool isExport, string status)
    {
        var options = FileOptions();
        using var first = new DynamoDbClient(options);
        using var second = new DynamoDbClient(options);
        if (isExport)
        {
            await SeedExportAsync(first);
            var opened = await StartExportAsync(first, PrimaryPrefix, "reused-token");
            await SetTransferStateAsync(options, isExport, opened.ExportArn, status, hoursSinceStart: 10, hoursSinceCompletion: 7);
            var replay = await StartExportAsync(second, PrimaryPrefix, "reused-token");
            Assert.Equal(opened.ExportArn, replay.ExportArn);
            await SetTransferStateAsync(options, isExport, opened.ExportArn, status, hoursSinceStart: 10, hoursSinceCompletion: 9);
            var fresh = await StartExportAsync(second, OtherPrefix, "reused-token");
            Assert.NotEqual(opened.ExportArn, fresh.ExportArn);
            Assert.Equal(fresh.ExportArn, (await StartExportAsync(first, OtherPrefix, "reused-token")).ExportArn);
            Assert.Equal(2, await CountExportsAsync(first));
            Assert.Equal(2, CountManifests());
        }
        else
        {
            await SeedImportAsync(PrimaryPrefix, "60");
            var opened = await StartImportAsync(first, TableA, PrimaryPrefix, "reused-token");
            await SetTransferStateAsync(options, isExport, opened.ImportArn, status, hoursSinceStart: 10, hoursSinceCompletion: 7);
            var replay = await StartImportAsync(second, TableA, PrimaryPrefix, "reused-token");
            Assert.Equal(opened.ImportArn, replay.ImportArn);
            await SetTransferStateAsync(options, isExport, opened.ImportArn, status, hoursSinceStart: 10, hoursSinceCompletion: 9);
            var fresh = await StartImportAsync(second, TableB, PrimaryPrefix, "reused-token");
            Assert.NotEqual(opened.ImportArn, fresh.ImportArn);
            Assert.Equal(fresh.ImportArn, (await StartImportAsync(first, TableB, PrimaryPrefix, "reused-token")).ImportArn);
            Assert.Equal(2, await CountImportsAsync(first));
            await AssertImportedAsync(first, fresh.ImportArn, TableB);
        }
    }

    [Fact]
    public async Task OmittedTokens_DoNotReplayOrReserveAnOperation()
    {
        using var client = CreateClient();
        await SeedExportAsync(client);
        var firstExport = await StartExportAsync(client, PrimaryPrefix, null);
        var secondExport = await StartExportAsync(client, PrimaryPrefix, null);
        Assert.NotEqual(firstExport.ExportArn, secondExport.ExportArn);
        Assert.Equal(2, await CountExportsAsync(client));
        Assert.Equal(2, CountManifests());

        var firstImport = await StartImportAsync(client, TableA, PrimaryPrefix, null);
        _ = await Assert.ThrowsAsync<ResourceInUseException>(() => StartImportAsync(client, TableA, PrimaryPrefix, null));
        var secondImport = await StartImportAsync(client, TableB, PrimaryPrefix, null);
        Assert.NotEqual(firstImport.ImportArn, secondImport.ImportArn);
        Assert.Equal(2, await CountImportsAsync(client));
    }

    [Fact]
    public async Task InvalidReplayRequests_StillReturnInputValidationErrors()
    {
        using var client = CreateClient();
        await SeedExportAsync(client);
        _ = await StartExportAsync(client, PrimaryPrefix, "token");
        _ = await StartImportAsync(client, TableA, PrimaryPrefix, "token");

        var invalidExport = await Assert.ThrowsAsync<AmazonDynamoDBException>(() => client.ExportTableToPointInTimeAsync(
            new ExportTableToPointInTimeRequest
            {
                TableArn = SourceArn,
                S3Bucket = root.FullName,
                S3Prefix = PrimaryPrefix,
                ClientToken = "token",
                ExportFormat = ExportFormat.ION
            }, Ct));
        var invalidImport = await Assert.ThrowsAsync<AmazonDynamoDBException>(() => client.ImportTableAsync(
            new ImportTableRequest
            {
                ClientToken = "token",
                S3BucketSource = new() { S3Bucket = root.FullName, S3KeyPrefix = PrimaryPrefix },
                TableCreationParameters = new() { TableName = TableA, KeySchema = [], AttributeDefinitions = Attributes() }
            }, Ct));

        Assert.Equal("ValidationException", invalidExport.ErrorCode);
        Assert.Equal("ValidationException", invalidImport.ErrorCode);
        Assert.Equal(1, await CountExportsAsync(client));
        Assert.Equal(1, await CountImportsAsync(client));
    }

    [Fact]
    public async Task ExistingStore_ReopensWithOldOperationsAndAcceptsNewTokens()
    {
        var options = FileOptions();
        ExportDescription export;
        ImportTableDescription import;
        using (var original = new DynamoDbClient(options))
        {
            await SeedExportAsync(original);
            export = await StartExportAsync(original, PrimaryPrefix, "previous-export");
            import = await StartImportAsync(original, TableA, PrimaryPrefix, "previous-import");
        }

        using (var connection = new SqliteConnection(options.ConnectionString))
        {
            await connection.OpenAsync(Ct);
            using var command = connection.CreateCommand();
            command.CommandText = "DROP TABLE transfer_tokens";
            Assert.Equal(0, await command.ExecuteNonQueryAsync(Ct));
        }

        using var upgraded = new DynamoDbClient(options);
        Assert.Equal("60", (await ReadExportAsync(upgraded, export.ExportArn)).Amount);
        await AssertImportedAsync(upgraded, import.ImportArn, TableA);
        var fresh = await StartExportAsync(upgraded, OtherPrefix, "new-token");
        var freshImport = await StartImportAsync(upgraded, TableB, OtherPrefix, "new-token");
        Assert.Equal(fresh.ExportArn, (await StartExportAsync(upgraded, OtherPrefix, "new-token")).ExportArn);
        Assert.Equal(freshImport.ImportArn, (await StartImportAsync(upgraded, TableB, OtherPrefix, "new-token")).ImportArn);
    }

    public void Dispose() => root.Delete(recursive: true);

    private static DynamoDbClient CreateClient() =>
        new(new DynamoDbLiteOptions($"Data Source=V230_{Guid.NewGuid():N};Mode=Memory;Cache=Shared"));

    private DynamoDbLiteOptions FileOptions() =>
        new($"Data Source={Path.Combine(root.FullName, "store.db")};Pooling=False", UseWriteAheadLog: true);

    private static DynamoDbLiteOptions SynchronizeFirstConnections(DynamoDbLiteOptions options, Barrier gate)
    {
        var arrivals = 0;
        return options with
        {
            ConnectionInitializer = _ =>
            {
                if (Interlocked.Increment(ref arrivals) <= 2 && !gate.SignalAndWait(TimeSpan.FromSeconds(10), Ct))
                    throw new TimeoutException("The two fixture clients did not reach their first connection.");
            }
        };
    }

    private static async Task SetTransferStateAsync(
        DynamoDbLiteOptions options, bool isExport, string arn, string status, int hoursSinceStart, int? hoursSinceCompletion)
    {
        using var connection = new SqliteConnection(options.ConnectionString);
        await connection.OpenAsync(Ct);
        using var command = connection.CreateCommand();
#pragma warning disable CA2100 // Both command templates are constants and bind every value.
        command.CommandText = isExport
            ? "UPDATE exports SET status = $status, start_time = $start, end_time = $finish WHERE export_arn = $arn"
            : "UPDATE imports SET status = $status, start_time = $start, end_time = $finish WHERE import_arn = $arn";
#pragma warning restore CA2100
        var now = DateTime.UtcNow;
        _ = command.Parameters.AddWithValue("$status", status);
        _ = command.Parameters.AddWithValue("$start", now.AddHours(-hoursSinceStart).ToString("O", CultureInfo.InvariantCulture));
        _ = command.Parameters.AddWithValue("$finish", hoursSinceCompletion is int hours
            ? now.AddHours(-hours).ToString("O", CultureInfo.InvariantCulture)
            : DBNull.Value);
        _ = command.Parameters.AddWithValue("$arn", arn);
        Assert.Equal(1, await command.ExecuteNonQueryAsync(Ct));
    }

    private static List<KeySchemaElement> Key() => [new() { AttributeName = "PK", KeyType = KeyType.HASH }];
    private static List<AttributeDefinition> Attributes() =>
        [new() { AttributeName = "PK", AttributeType = ScalarAttributeType.S }];

    private async Task SeedImportAsync(string prefix, string amount)
    {
        var directory = root.CreateSubdirectory(Path.Combine(prefix, "AWSDynamoDB", "fixture", "data"));
        var line = JsonSerializer.Serialize(new
        {
            Item = new { PK = new { S = OrderId }, amount = new { N = amount } }
        });
        await File.WriteAllTextAsync(Path.Combine(directory.FullName, "00000000.json"), line + "\n", Ct);
    }

    private ImportTableRequest ImportRequest(string table, string prefix, string? token) =>
        new()
        {
            ClientToken = token,
            S3BucketSource = new() { S3Bucket = root.FullName, S3KeyPrefix = prefix },
            InputFormat = InputFormat.DYNAMODB_JSON,
            InputCompressionType = InputCompressionType.NONE,
            TableCreationParameters = new() { TableName = table, KeySchema = Key(), AttributeDefinitions = Attributes() }
        };

    private async Task<ImportTableDescription> StartImportAsync(DynamoDbClient client, string table, string prefix, string? token) =>
        (await client.ImportTableAsync(ImportRequest(table, prefix, token), Ct)).ImportTableDescription;

    private static async Task AssertImportedAsync(DynamoDbClient client, string arn, string table)
    {
        var summary = (await client.DescribeImportAsync(new DescribeImportRequest { ImportArn = arn }, Ct)).ImportTableDescription;
        Assert.Equal(ImportStatus.COMPLETED, summary.ImportStatus);
        Assert.Equal(1, summary.ImportedItemCount);
        Assert.Equal("60", await TableAmountAsync(client, table));
    }

    private static async Task<string> TableAmountAsync(DynamoDbClient client, string table)
    {
        var row = Assert.Single((await client.ScanAsync(new ScanRequest { TableName = table }, Ct)).Items);
        Assert.Equal(OrderId, row["PK"].S);
        return row["amount"].N;
    }

    private static async Task<int> CountImportsAsync(DynamoDbClient client) =>
        (await client.ListImportsAsync(new ListImportsRequest(), Ct)).ImportSummaryList.Count;

    private static async Task SeedExportAsync(DynamoDbClient client)
    {
        _ = await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = SourceTable,
            KeySchema = Key(),
            AttributeDefinitions = Attributes()
        }, Ct);
        await PutAmountAsync(client, "60");
    }

    private static async Task PutAmountAsync(DynamoDbClient client, string amount) =>
        _ = await client.PutItemAsync(new PutItemRequest
        {
            TableName = SourceTable,
            Item = new Dictionary<string, AttributeValue> { ["PK"] = new() { S = OrderId }, ["amount"] = new() { N = amount } }
        }, Ct);

    private async Task<ExportDescription> StartExportAsync(DynamoDbClient client, string prefix, string? token) =>
        (await client.ExportTableToPointInTimeAsync(new ExportTableToPointInTimeRequest
        {
            ClientToken = token,
            TableArn = SourceArn,
            S3Bucket = root.FullName,
            S3Prefix = prefix,
            ExportFormat = ExportFormat.DYNAMODB_JSON
        }, Ct)).ExportDescription;

    private static async Task<int> CountExportsAsync(DynamoDbClient client) =>
        (await client.ListExportsAsync(new ListExportsRequest(), Ct)).ExportSummaries.Count;

    private int CountManifests() =>
        Directory.GetFiles(root.FullName, "manifest-summary.json", SearchOption.AllDirectories).Length;

    private static async Task<(string? Amount, string ManifestHash, string DataHash)> ReadExportAsync(DynamoDbClient client, string arn)
    {
        var description = (await client.DescribeExportAsync(new DescribeExportRequest { ExportArn = arn }, Ct)).ExportDescription;
        Assert.Equal(ExportStatus.COMPLETED, description.ExportStatus);
        var manifestPath = description.ExportManifest;
        var directory = Path.GetDirectoryName(manifestPath);
        Assert.NotNull(directory);
        var manifestBytes = await File.ReadAllBytesAsync(manifestPath, Ct);
        using var manifest = JsonDocument.Parse(manifestBytes);
        Assert.Equal(arn, manifest.RootElement.GetProperty("exportArn").GetString());
        Assert.Equal(1, manifest.RootElement.GetProperty("itemCount").GetInt64());
        var dataPath = Assert.Single(Directory.GetFiles(Path.Combine(directory, "data")));
        var dataBytes = await File.ReadAllBytesAsync(dataPath, Ct);
        using var data = JsonDocument.Parse(dataBytes);
        var item = data.RootElement.GetProperty("Item");
        Assert.Equal(OrderId, item.GetProperty("PK").GetProperty("S").GetString());
        return (
            item.GetProperty("amount").GetProperty("N").GetString(),
            Convert.ToHexString(SHA256.HashData(manifestBytes)),
            Convert.ToHexString(SHA256.HashData(dataBytes)));
    }
}
