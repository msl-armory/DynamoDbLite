using System.Data.Common;

namespace DynamoDbLite.Tests.Fixtures;

// A working in-memory store that fails an import on demand, which real SQLite will not do to
// order: its item writes fail after a set number succeed, or recording the import fails.
internal sealed class ImportFaultStore(DynamoDbLiteOptions options, int failWritesAfter = int.MaxValue, bool failImportRecord = false)
    : InMemoryTestStore(options)
{
    private int writes;
    private int failedRecord;

    internal override Task<string?> PutItemAsync(
        string tableName, string pk, string sk, string itemJson,
        double? skNum = null, double? ttlEpoch = null, double? nowEpoch = null,
        CancellationToken cancellationToken = default) =>
        Interlocked.Increment(ref writes) > failWritesAfter
            ? throw new InvalidOperationException("simulated write failure")
            : base.PutItemAsync(tableName, pk, sk, itemJson, skNum, ttlEpoch, nowEpoch, cancellationToken);

    internal override Task CreateImportRecordAsync(
        DbConnection connection, DbTransaction transaction,
        string importArn, string tableName, string format, string compression,
        string bucket, string prefix, string tableCreationJson, string startTime, string? clientToken) =>
        failImportRecord && Interlocked.Exchange(ref failedRecord, 1) == 0
            ? throw new InvalidOperationException("simulated import record failure")
            : base.CreateImportRecordAsync(
                connection, transaction, importArn, tableName, format, compression, bucket, prefix, tableCreationJson,
                startTime, clientToken);
}
