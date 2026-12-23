using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Dapper;
using DynamoDbLite.Expressions;
using DynamoDbLite.Serialization;
using DynamoDbLite.SqliteStores.Models;
using Microsoft.Data.Sqlite;
using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace DynamoDbLite.SqliteStores;

internal abstract class SqliteStore
    : IDisposable
{
    protected readonly string ConnectionString;
    private readonly ConcurrentDictionary<string, DateTime> lastCleanupByTable = new();
    private readonly string connectionPragmaSql;
    private readonly Action<SqliteConnection>? connectionInitializer;
    private readonly ConcurrentDictionary<string, Lazy<TableMetadata?>> metadataCache = new();

    protected SqliteStore(
        DynamoDbLiteOptions options,
        bool createTables = true)
    {
        // Don't force Mode or Pooling: their defaults (ReadWriteCreate, true) are already
        // correct, and forcing Mode overwrites a caller's Mode=Memory — turning an in-memory
        // store into an on-disk file. Only ForeignKeys needs a non-default default.
        var builder = new SqliteConnectionStringBuilder(options.ConnectionString);
        builder.ForeignKeys ??= true;

        ConnectionString = builder.ToString();
        connectionPragmaSql = BuildConnectionPragmaSql(options.Pragmas);
        connectionInitializer = options.ConnectionInitializer;

        if (createTables)
            CreateTables();
    }

    // Library defaults run on every per-operation connection, followed by the caller's pragmas (validated for
    // injection safety since pragma values cannot be parameterized). Built once here, not per connection open.
    private static string BuildConnectionPragmaSql(IReadOnlyList<KeyValuePair<string, string>> pragmas)
    {
        var sql = new StringBuilder("PRAGMA synchronous=NORMAL; PRAGMA temp_store=MEMORY;");
        foreach (var (name, value) in pragmas)
        {
            PragmaValidator.Validate(name, value);
            _ = sql.Append(" PRAGMA ").Append(name).Append('=').Append(value).Append(';');
        }

        return sql.ToString();
    }

    protected void CreateTables()
    {
        using var connection = new SqliteConnection(ConnectionString);
        connection.Open();
        _ = connection.Execute("""
            CREATE TABLE IF NOT EXISTS tables (
                table_name                      TEXT NOT NULL PRIMARY KEY,
                key_schema_json                 TEXT NOT NULL,
                attribute_definitions_json       TEXT NOT NULL,
                provisioned_throughput_json      TEXT NOT NULL DEFAULT '{}',
                global_secondary_indexes_json   TEXT NOT NULL DEFAULT '[]',
                local_secondary_indexes_json    TEXT NOT NULL DEFAULT '[]',
                created_at                      TEXT NOT NULL,
                status                          TEXT NOT NULL DEFAULT 'ACTIVE'
            );

            CREATE TABLE IF NOT EXISTS items (
                table_name  TEXT NOT NULL,
                pk          TEXT NOT NULL,
                sk          TEXT NOT NULL DEFAULT '',
                sk_num      REAL,
                ttl_epoch   REAL,
                item_json   TEXT NOT NULL,
                PRIMARY KEY (table_name, pk, sk)
            );

            CREATE TABLE IF NOT EXISTS ttl_config (
                table_name      TEXT PRIMARY KEY,
                attribute_name  TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS table_tags (
                table_name  TEXT NOT NULL,
                tag_key     TEXT NOT NULL,
                tag_value   TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (table_name, tag_key)
            );

            CREATE TABLE IF NOT EXISTS exports (
                export_arn      TEXT PRIMARY KEY,
                table_name      TEXT NOT NULL,
                status          TEXT NOT NULL DEFAULT 'IN_PROGRESS',
                export_format   TEXT NOT NULL DEFAULT 'DYNAMODB_JSON',
                s3_bucket       TEXT NOT NULL,
                s3_prefix       TEXT NOT NULL DEFAULT '',
                export_manifest TEXT,
                item_count      INTEGER,
                billed_size     INTEGER,
                start_time      TEXT NOT NULL,
                end_time        TEXT,
                failure_code    TEXT,
                failure_message TEXT,
                client_token    TEXT
            );

            CREATE TABLE IF NOT EXISTS imports (
                import_arn          TEXT PRIMARY KEY,
                table_name          TEXT NOT NULL,
                status              TEXT NOT NULL DEFAULT 'IN_PROGRESS',
                input_format        TEXT NOT NULL DEFAULT 'DYNAMODB_JSON',
                input_compression   TEXT NOT NULL DEFAULT 'NONE',
                s3_bucket           TEXT NOT NULL,
                s3_key_prefix       TEXT NOT NULL DEFAULT '',
                table_creation_json TEXT NOT NULL,
                imported_count      INTEGER,
                processed_count     INTEGER,
                processed_bytes     INTEGER,
                error_count         INTEGER DEFAULT 0,
                start_time          TEXT NOT NULL,
                end_time            TEXT,
                failure_code        TEXT,
                failure_message     TEXT,
                client_token        TEXT
            );

            CREATE TABLE IF NOT EXISTS transfer_tokens (
                operation       TEXT NOT NULL,
                client_token    TEXT NOT NULL,
                request_hash    TEXT NOT NULL,
                operation_arn   TEXT NOT NULL,
                PRIMARY KEY (operation, client_token)
            );
            """);

        EnsureTtlEpochColumn(connection);

        // Indexes are created in a separate Execute() call because
        // Microsoft.Data.Sqlite prepares every statement in a batch up front;
        // a CREATE INDEX prepared alongside the CREATE TABLE that defines its
        // columns fails because the table doesn't exist at prepare time.
        _ = connection.Execute("""
            -- Partial index for the TTL sweep; most items have no TTL,
            -- so excluding NULL rows keeps the index small.
            CREATE INDEX IF NOT EXISTS idx_items_ttl_epoch
                ON items (ttl_epoch)
                WHERE ttl_epoch IS NOT NULL;

            -- Partial composite index for numeric sort-key range queries
            -- (BETWEEN / <= on N-typed sort keys). Without this, the engine
            -- locates the partition via the primary key then linearly scans
            -- the partition filtering on sk_num.
            CREATE INDEX IF NOT EXISTS idx_items_sk_num
                ON items (table_name, pk, sk_num)
                WHERE sk_num IS NOT NULL;
            """);

        MigrateToCanonicalNumberKeys(connection);
    }

    private const long CanonicalNumberKeysVersion = 1;

    // A database written before number keys were canonical can hold "1.0" or "01" as a key, which no
    // lookup reaches. Rewrites those keys once and records that in user_version; a new database has no
    // tables to visit.
    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "Index table names come from IndexTableName over stored table and index names, as everywhere in this store.")]
    private static void MigrateToCanonicalNumberKeys(SqliteConnection connection)
    {
        const string versionSql = "PRAGMA user_version";
        if (connection.ExecuteScalar<long>(versionSql) >= CanonicalNumberKeysVersion)
            return;

        using var transaction = connection.BeginTransaction(deferred: false);
        if (connection.ExecuteScalar<long>(versionSql, transaction: transaction) >= CanonicalNumberKeysVersion)
            return;

        var tables = connection.Query<TableKeysRow>(
            """
            SELECT
                table_name                      AS TableName,
                key_schema_json                 AS KeySchemaJson,
                attribute_definitions_json      AS AttributeDefinitionsJson,
                global_secondary_indexes_json   AS GlobalSecondaryIndexesJson,
                local_secondary_indexes_json    AS LocalSecondaryIndexesJson
            FROM tables
            """,
            transaction: transaction).AsList();

        foreach (var table in tables)
        {
            var attributeDefinitions = DeserializeAttributeDefinitions(table.AttributeDefinitionsJson);
            if (!attributeDefinitions.Exists(static d => d.AttributeType == ScalarAttributeType.N))
                continue;

            var keySchema = DeserializeKeySchema(table.KeySchemaJson);
            var changed = false;
            var rows = connection.Query<ItemRow>(
                "SELECT pk AS Pk, sk AS Sk, item_json AS ItemJson FROM items WHERE table_name = @TableName",
                new { table.TableName },
                transaction).AsList();
            foreach (var row in rows)
            {
                var item = AttributeValueSerializer.Deserialize(row.ItemJson);
                var canonical = KeyHelper.WithCanonicalKeyNumbers(item, attributeDefinitions);
                if (ReferenceEquals(canonical, item))
                    continue;

                changed = true;
                var (pk, sk) = KeyHelper.ExtractKeys(canonical, keySchema, attributeDefinitions);

                // OR REPLACE drops a row that already holds the canonical key: equal keys are one item.
                _ = connection.Execute(
                    """
                    UPDATE OR REPLACE items SET pk = @pk, sk = @sk, item_json = @itemJson
                    WHERE table_name = @tableName AND pk = @oldPk AND sk = @oldSk
                    """,
                    new { pk, sk, itemJson = AttributeValueSerializer.Serialize(canonical), tableName = table.TableName, oldPk = row.Pk, oldSk = row.Sk },
                    transaction);
            }

            List<IndexDefinition> indexes =
            [
                .. DeserializeIndexDefinitions(table.GlobalSecondaryIndexesJson),
                .. DeserializeIndexDefinitions(table.LocalSecondaryIndexesJson)
            ];
            if (!changed || indexes.Count == 0)
                continue;

            var items = connection.Query<(string Pk, string Sk, double? TtlEpoch, string ItemJson)>(
                "SELECT pk, sk, ttl_epoch, item_json FROM items WHERE table_name = @TableName",
                new { table.TableName },
                transaction).AsList();
            foreach (var index in indexes)
            {
                var idxTable = IndexTableName(table.TableName, index.IndexName);
                _ = connection.Execute($"""DELETE FROM "{idxTable}" """, transaction: transaction);
                foreach (var (tablePk, tableSk, ttlEpoch, itemJson) in items)
                {
                    if (KeyHelper.TryExtractIndexKeys(AttributeValueSerializer.Deserialize(itemJson), index.KeySchema, attributeDefinitions) is not var (indexPk, indexSk))
                        continue;

                    _ = connection.Execute(
                        $"""
                        INSERT INTO "{idxTable}" (pk, sk, sk_num, table_pk, table_sk, ttl_epoch, item_json)
                        VALUES (@indexPk, @indexSk, @indexSkNum, @tablePk, @tableSk, @ttlEpoch, @itemJson)
                        """,
                        new
                        {
                            indexPk,
                            indexSk,
                            indexSkNum = ComputeIndexSkNum(indexSk, index.KeySchema, attributeDefinitions),
                            tablePk,
                            tableSk,
                            ttlEpoch,
                            itemJson
                        },
                        transaction);
                }
            }
        }

        _ = connection.Execute($"PRAGMA user_version = {CanonicalNumberKeysVersion}", transaction: transaction);
        transaction.Commit();
    }

    private static void EnsureTtlEpochColumn(SqliteConnection connection)
    {
        var exists = connection.ExecuteScalar<long>(
            "SELECT COUNT(*) FROM pragma_table_info('items') WHERE name = 'ttl_epoch'");
        if (exists > 0)
            return;

        _ = connection.Execute("ALTER TABLE items ADD COLUMN ttl_epoch REAL");
    }

    protected abstract Task<DbConnection> OpenConnectionAsync(CancellationToken ct);

    // Applies the library + caller pragmas, then the optional caller initializer, to a freshly opened
    // per-operation connection. Setup connections (schema creation, WAL enable, in-memory keep-alive) bypass this.
    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "connectionPragmaSql is built from library constants plus pragma names/values validated by PragmaValidator (identifier names; signed-integer or keyword values). PRAGMA values cannot be parameterized, and the validation rejects anything that could break out of the statement.")]
    protected async Task PrepareConnectionAsync(SqliteConnection connection, CancellationToken ct)
    {
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = connectionPragmaSql;
            _ = await cmd.ExecuteNonQueryAsync(ct);
        }

        connectionInitializer?.Invoke(connection);
    }

    // Synchronous counterpart to OpenConnectionAsync + PrepareConnectionAsync, used by the metadata
    // cache's load-on-miss (which runs inside a Lazy<T> factory). Applies the same pragmas and
    // initializer so the read connection behaves like an operational connection.
    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "connectionPragmaSql is built from library constants plus pragma names/values validated by PragmaValidator (identifier names; signed-integer or keyword values). PRAGMA values cannot be parameterized, and the validation rejects anything that could break out of the statement.")]
    private SqliteConnection OpenConnectionSync()
    {
        var connection = new SqliteConnection(ConnectionString);
        connection.Open();
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = connectionPragmaSql;
            _ = cmd.ExecuteNonQuery();
        }

        connectionInitializer?.Invoke(connection);
        return connection;
    }

    internal static double NowEpoch() => DateTimeOffset.UtcNow.ToUnixTimeSeconds();

    // ── TTL config CRUD ──────────────────────────────────────────────

    internal async Task SetTtlConfigAsync(string tableName, string attributeName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        _ = await connection.ExecuteAsync(
            """
            INSERT INTO ttl_config (table_name, attribute_name) VALUES (@tableName, @attributeName)
            ON CONFLICT (table_name) DO UPDATE SET attribute_name = @attributeName
            """,
            new { tableName, attributeName });
        InvalidateMetadata(tableName);
    }

    internal async Task RemoveTtlConfigAsync(string tableName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        _ = await connection.ExecuteAsync(
            "DELETE FROM ttl_config WHERE table_name = @tableName",
            new { tableName });
        InvalidateMetadata(tableName);
    }

    internal async Task<string?> GetTtlAttributeNameAsync(string tableName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        return await connection.QuerySingleOrDefaultAsync<string>(
            "SELECT attribute_name FROM ttl_config WHERE table_name = @tableName",
            new { tableName });
    }

    // ── Tag CRUD ──────────────────────────────────────────────────

    internal static string ExtractTableNameFromArn(string? arn)
    {
        if (string.IsNullOrWhiteSpace(arn))
            throw Validation.Error("Invalid TableArn");

        var slashIndex = arn.LastIndexOf('/');
        return slashIndex < 0 || slashIndex == arn.Length - 1
            ? throw Validation.Error("Invalid TableArn")
            : arn[(slashIndex + 1)..];
    }

    internal async Task SetTagsAsync(string tableName, List<(string Key, string Value)> tags, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        foreach (var (key, value) in tags)
        {
            _ = await connection.ExecuteAsync(
                """
                INSERT INTO table_tags (table_name, tag_key, tag_value) VALUES (@tableName, @key, @value)
                ON CONFLICT (table_name, tag_key) DO UPDATE SET tag_value = @value
                """,
                new { tableName, key, value });
        }
    }

    internal async Task RemoveTagsAsync(string tableName, List<string> tagKeys, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        foreach (var tagKey in tagKeys)
        {
            _ = await connection.ExecuteAsync(
                "DELETE FROM table_tags WHERE table_name = @tableName AND tag_key = @tagKey",
                new { tableName, tagKey });
        }
    }

    internal async Task<List<(string Key, string Value)>> GetTagsAsync(string tableName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var rows = await connection.QueryAsync<(string Key, string Value)>(
            "SELECT tag_key AS Key, tag_value AS Value FROM table_tags WHERE table_name = @tableName",
            new { tableName });
        return rows.AsList();
    }

    internal async Task<bool> TableExistsAsync(string tableName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        return await connection.ExecuteScalarAsync<int>(
            "SELECT COUNT(1) FROM tables WHERE table_name = @tableName",
            new { tableName }) > 0;
    }

    private const int SqliteConstraintPrimaryKey = 1555;
    private const int SqliteConstraintUnique = 2067;

    internal async Task CreateTableAsync(
        string tableName,
        List<KeySchemaElement> keySchema,
        List<AttributeDefinition> attributeDefinitions,
        ProvisionedThroughput? provisionedThroughput,
        List<IndexDefinition>? gsiDefinitions,
        List<IndexDefinition>? lsiDefinitions,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await CreateTableCoreAsync(connection, transaction, tableName, keySchema, attributeDefinitions,
            provisionedThroughput, gsiDefinitions, lsiDefinitions);
        await transaction.CommitAsync(cancellationToken);
        InvalidateMetadata(tableName);
    }

    private static async Task CreateTableCoreAsync(
        DbConnection connection, DbTransaction transaction,
        string tableName,
        List<KeySchemaElement> keySchema,
        List<AttributeDefinition> attributeDefinitions,
        ProvisionedThroughput? provisionedThroughput,
        List<IndexDefinition>? gsiDefinitions,
        List<IndexDefinition>? lsiDefinitions)
    {
        var now = Timestamp.Now();
        var keySchemaJson = JsonSerializer.Serialize(keySchema.Select(static k =>
            new { k.AttributeName, KeyType = k.KeyType.Value }).ToList());
        var attrDefsJson = JsonSerializer.Serialize(attributeDefinitions.Select(static a =>
            new { a.AttributeName, AttributeType = a.AttributeType.Value }).ToList());
        var throughputJson = provisionedThroughput is not null
            ? JsonSerializer.Serialize(new
            {
                provisionedThroughput.ReadCapacityUnits,
                provisionedThroughput.WriteCapacityUnits
            })
            : "{}";
        var gsiJson = (gsiDefinitions ?? []).ToJson();
        var lsiJson = (lsiDefinitions ?? []).ToJson();

        // The key decides whether the table exists, so a create race has one winner.
        try
        {
            _ = await connection.ExecuteAsync("""
                INSERT INTO tables (table_name, key_schema_json, attribute_definitions_json, provisioned_throughput_json, global_secondary_indexes_json, local_secondary_indexes_json, created_at, status)
                VALUES (@tableName, @keySchemaJson, @attrDefsJson, @throughputJson, @gsiJson, @lsiJson, @now, 'ACTIVE')
                """,
                new { tableName, keySchemaJson, attrDefsJson, throughputJson, gsiJson, lsiJson, now },
                transaction);
        }
        catch (SqliteException ex) when (ex.SqliteExtendedErrorCode is SqliteConstraintPrimaryKey or SqliteConstraintUnique)
        {
            throw new ResourceInUseException($"Table already exists: {tableName}");
        }

        foreach (var idx in gsiDefinitions ?? [])
            await CreateIndexTableAsync(connection, tableName, idx.IndexName, transaction);

        foreach (var idx in lsiDefinitions ?? [])
            await CreateIndexTableAsync(connection, tableName, idx.IndexName, transaction);
    }

    internal async Task DeleteTableAsync(string tableName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        var indexes = await GetIndexDefinitionsAsync(connection, tableName, transaction);
        foreach (var idx in indexes)
            await DropIndexTableAsync(connection, tableName, idx.IndexName, transaction);

        _ = await connection.ExecuteAsync(
            "DELETE FROM items WHERE table_name = @tableName",
            new { tableName },
            transaction);

        _ = await connection.ExecuteAsync(
            "DELETE FROM tables WHERE table_name = @tableName",
            new { tableName },
            transaction);

        _ = await connection.ExecuteAsync(
            "DELETE FROM ttl_config WHERE table_name = @tableName",
            new { tableName },
            transaction);

        _ = await connection.ExecuteAsync(
            "DELETE FROM table_tags WHERE table_name = @tableName",
            new { tableName },
            transaction);

        await transaction.CommitAsync(cancellationToken);
        InvalidateMetadata(tableName);
    }

    internal async Task<TableDescription?> GetTableDescriptionAsync(string tableName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var row = await connection.QuerySingleOrDefaultAsync<TableRow>(
            """
            SELECT
                table_name                      AS TableName,
                key_schema_json                 AS KeySchemaJson,
                attribute_definitions_json       AS AttributeDefinitionsJson,
                provisioned_throughput_json      AS ProvisionedThroughputJson,
                global_secondary_indexes_json   AS GlobalSecondaryIndexesJson,
                local_secondary_indexes_json    AS LocalSecondaryIndexesJson,
                created_at                      AS CreatedAt,
                status                          AS Status
            FROM tables
            WHERE table_name = @tableName
            """,
            new { tableName });

        if (row is null)
            return null;

        // ItemCount and TableSizeBytes are derived, not stored — computed here on the rare
        // DescribeTable path rather than recomputed on every write. (DynamoDB reports these
        // approximately anyway; we report them exactly as of the read.)
        var (itemCount, tableSizeBytes) = await connection.QuerySingleAsync<(long ItemCount, long TableSizeBytes)>(
            "SELECT COUNT(1) AS ItemCount, COALESCE(SUM(LENGTH(item_json)), 0) AS TableSizeBytes FROM items WHERE table_name = @tableName",
            new { tableName });

        return ToTableDescription(row, itemCount, tableSizeBytes);
    }

    internal async Task<KeySchemaInfo?> GetKeySchemaAsync(string tableName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var row = await connection.QuerySingleOrDefaultAsync<KeySchemaRow>(
            """
            SELECT
                key_schema_json             AS KeySchemaJson,
                attribute_definitions_json   AS AttributeDefinitionsJson
            FROM tables
            WHERE table_name = @tableName
            """,
            new { tableName });

        return row is null
            ? null
            : new KeySchemaInfo(DeserializeKeySchema(row.KeySchemaJson), DeserializeAttributeDefinitions(row.AttributeDefinitionsJson));
    }

    // Returns the table's metadata (key schema, attribute and index definitions, TTL attribute) from an
    // in-process cache, loading it once per table on a miss. The cache is invalidated on the DDL paths that
    // change this metadata (see InvalidateMetadata call sites). Synchronous: a hit is a dictionary lookup
    // and a miss is one synchronous SQLite read, so the batch write path no longer awaits per table.
    internal TableMetadata? GetBatchWriteMetadata(string tableName)
    {
        var lazy = metadataCache.GetOrAdd(
            tableName,
            static (key, store) => new Lazy<TableMetadata?>(() => store.LoadTableMetadata(key)),
            this);

        var metadata = lazy.Value;
        if (metadata is null)
            // Never cache "table not found" — a later CreateTable must be visible. Remove only if it is
            // still our lazy, so a concurrent re-add (e.g. once the table exists) is not clobbered.
            _ = metadataCache.TryRemove(new KeyValuePair<string, Lazy<TableMetadata?>>(tableName, lazy));

        return metadata;
    }

    // Key schema, attribute definitions, and index definitions all live in the single `tables` row; the
    // TTL attribute joins from `ttl_config`. One synchronous round-trip, run only on a cache miss.
    private TableMetadata? LoadTableMetadata(string tableName)
    {
        using var connection = OpenConnectionSync();
        var row = connection.QuerySingleOrDefault<BatchWriteMetadataRow>(
            """
            SELECT
                t.key_schema_json               AS KeySchemaJson,
                t.attribute_definitions_json     AS AttributeDefinitionsJson,
                t.global_secondary_indexes_json AS GlobalSecondaryIndexesJson,
                t.local_secondary_indexes_json  AS LocalSecondaryIndexesJson,
                c.attribute_name                AS TtlAttributeName
            FROM tables t
            LEFT JOIN ttl_config c ON c.table_name = t.table_name
            WHERE t.table_name = @tableName
            """,
            new { tableName });

        if (row is null)
            return null;

        var keyInfo = new KeySchemaInfo(
            DeserializeKeySchema(row.KeySchemaJson),
            DeserializeAttributeDefinitions(row.AttributeDefinitionsJson));

        List<IndexDefinition> indexes =
        [
            .. DeserializeIndexDefinitions(row.GlobalSecondaryIndexesJson),
            .. DeserializeIndexDefinitions(row.LocalSecondaryIndexesJson)
        ];

        return new TableMetadata(keyInfo, row.TtlAttributeName, indexes);
    }

    private void InvalidateMetadata(string tableName) => _ = metadataCache.TryRemove(tableName, out _);

    // Overridable so a test can fail an import's write mid-flight, which real SQLite will not do to order.
    internal virtual async Task<string?> PutItemAsync(string tableName, string pk, string sk, string itemJson, double? skNum = null, double? ttlEpoch = null, double? nowEpoch = null, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var oldJson = await PutItemCoreAsync(connection, transaction, tableName, pk, sk, itemJson, skNum, ttlEpoch, nowEpoch ?? NowEpoch());
        await transaction.CommitAsync(cancellationToken);
        return oldJson;
    }

    private static async Task<string?> PutItemCoreAsync(
        DbConnection connection,
        DbTransaction transaction,
        string tableName,
        string pk,
        string sk,
        string itemJson,
        double? skNum,
        double? ttlEpoch,
        double nowEpoch)
    {
        var oldJson = await connection.QuerySingleOrDefaultAsync<string>(
            "SELECT item_json FROM items WHERE table_name = @tableName AND pk = @pk AND sk = @sk AND (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)",
            new { tableName, pk, sk, nowEpoch },
            transaction);

        _ = await connection.ExecuteAsync(
            """
            INSERT INTO items (table_name, pk, sk, sk_num, ttl_epoch, item_json)
            VALUES (@tableName, @pk, @sk, @skNum, @ttlEpoch, @itemJson)
            ON CONFLICT (table_name, pk, sk) DO UPDATE SET item_json = @itemJson, sk_num = @skNum, ttl_epoch = @ttlEpoch
            """,
            new { tableName, pk, sk, skNum, ttlEpoch, itemJson },
            transaction);

        return oldJson;
    }

    internal async Task<string?> GetItemAsync(string tableName, string pk, string sk, double? nowEpoch = null, CancellationToken cancellationToken = default)
    {
        var epoch = nowEpoch ?? NowEpoch();
        using var connection = await OpenConnectionAsync(cancellationToken);
        return await connection.QuerySingleOrDefaultAsync<string>(
            "SELECT item_json FROM items WHERE table_name = @tableName AND pk = @pk AND sk = @sk AND (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)",
            new { tableName, pk, sk, nowEpoch = epoch });
    }

    internal async Task<string?> DeleteItemAsync(string tableName, string pk, string sk, double? nowEpoch = null, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var oldJson = await DeleteItemCoreAsync(connection, transaction, tableName, pk, sk, nowEpoch);
        await transaction.CommitAsync(cancellationToken);
        return oldJson;
    }

    private static async Task<string?> DeleteItemCoreAsync(
        DbConnection connection,
        DbTransaction transaction,
        string tableName,
        string pk,
        string sk,
        double? nowEpoch = null)
    {
        var epoch = nowEpoch ?? NowEpoch();
        var oldJson = await connection.QuerySingleOrDefaultAsync<string>(
            "SELECT item_json FROM items WHERE table_name = @tableName AND pk = @pk AND sk = @sk AND (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)",
            new { tableName, pk, sk, nowEpoch = epoch },
            transaction);

        if (oldJson is not null)
        {
            _ = await connection.ExecuteAsync(
                "DELETE FROM items WHERE table_name = @tableName AND pk = @pk AND sk = @sk",
                new { tableName, pk, sk },
                transaction);
        }

        return oldJson;
    }

    internal async Task<List<ItemRow>> QueryItemsAsync(
        string tableName,
        string pkValue,
        string? skWhereSql,
        DynamicParameters? skParams,
        string orderByColumn,
        bool ascending,
        int? limit,
        string? exclusiveStartSk,
        double? nowEpoch = null,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var parameters = new DynamicParameters();
        parameters.Add("@tableName", tableName);
        parameters.Add("@pk", pkValue);
        parameters.Add("@nowEpoch", nowEpoch ?? NowEpoch());

        if (skParams is not null)
            parameters.AddDynamicParams(skParams);

        var sql = new StringBuilder("SELECT pk AS Pk, sk AS Sk, item_json AS ItemJson FROM items WHERE table_name = @tableName AND pk = @pk AND (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)");

        if (skWhereSql is not null)
            _ = sql.Append(" AND ").Append(skWhereSql);

        if (exclusiveStartSk is not null)
        {
            var skOp = ascending ? ">" : "<";
            parameters.Add("@esSk", exclusiveStartSk);
            _ = sql.Append(" AND ").Append(orderByColumn).Append(' ').Append(skOp).Append(" @esSk");
        }

        var direction = ascending ? "ASC" : "DESC";
        _ = sql.Append(" ORDER BY ").Append(orderByColumn).Append(' ').Append(direction);

        if (limit is not null)
        {
            parameters.Add("@limit", limit.Value);
            _ = sql.Append(" LIMIT @limit");
        }

        return (await connection.QueryAsync<ItemRow>(sql.ToString(), parameters)).AsList();
    }

    internal async Task<List<ItemRow>> ScanItemsAsync(
        string tableName,
        int? limit,
        string? exclusiveStartPk,
        string? exclusiveStartSk,
        double? nowEpoch = null,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var parameters = new DynamicParameters();
        parameters.Add("@tableName", tableName);
        parameters.Add("@nowEpoch", nowEpoch ?? NowEpoch());

        var sql = new StringBuilder("SELECT pk AS Pk, sk AS Sk, item_json AS ItemJson FROM items WHERE table_name = @tableName AND (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)");

        if (exclusiveStartPk is not null)
        {
            parameters.Add("@esPk", exclusiveStartPk);
            parameters.Add("@esSk", exclusiveStartSk ?? string.Empty);
            _ = sql.Append(" AND (pk > @esPk OR (pk = @esPk AND sk > @esSk))");
        }

        _ = sql.Append(" ORDER BY pk, sk");

        if (limit is not null)
        {
            parameters.Add("@limit", limit.Value);
            _ = sql.Append(" LIMIT @limit");
        }

        return (await connection.QueryAsync<ItemRow>(sql.ToString(), parameters)).AsList();
    }

    internal async Task<List<string>> ListTableNamesAsync(string? exclusiveStartTableName, int limit, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);

        if (exclusiveStartTableName is not null)
        {
            return (await connection.QueryAsync<string>(
                "SELECT table_name FROM tables WHERE table_name > @exclusiveStartTableName ORDER BY table_name LIMIT @limit",
                new { exclusiveStartTableName, limit })).AsList();
        }

        return (await connection.QueryAsync<string>(
            "SELECT table_name FROM tables ORDER BY table_name LIMIT @limit",
            new { limit })).AsList();
    }

    private static TableDescription ToTableDescription(TableRow row, long itemCount, long tableSizeBytes)
    {
        var keySchema = DeserializeKeySchema(row.KeySchemaJson);
        var attributeDefinitions = DeserializeAttributeDefinitions(row.AttributeDefinitionsJson);
        var throughput = DeserializeProvisionedThroughput(row.ProvisionedThroughputJson);
        var createdAt = Timestamp.Parse(row.CreatedAt);
        var gsiDefs = DeserializeIndexDefinitions(row.GlobalSecondaryIndexesJson);
        var lsiDefs = DeserializeIndexDefinitions(row.LocalSecondaryIndexesJson);

        var description = new TableDescription
        {
            TableName = row.TableName,
            TableStatus = row.Status,
            KeySchema = keySchema,
            AttributeDefinitions = attributeDefinitions,
            // UpdateTable ignores ProvisionedThroughput, so it never changes and AWS omits LastIncrease/LastDecreaseDateTime.
            ProvisionedThroughput = new ProvisionedThroughputDescription
            {
                ReadCapacityUnits = throughput?.ReadCapacityUnits ?? 0,
                WriteCapacityUnits = throughput?.WriteCapacityUnits ?? 0,
#pragma warning disable DynamoDB1003 // the SDK model says minimum 1, but AWS returns 0
                NumberOfDecreasesToday = 0
#pragma warning restore DynamoDB1003
            },
            CreationDateTime = createdAt,
            ItemCount = itemCount,
            TableSizeBytes = tableSizeBytes,
            TableArn = TableArn(row.TableName)
        };

        if (gsiDefs.Count > 0)
        {
            description.GlobalSecondaryIndexes = [.. gsiDefs.Select(idx => new GlobalSecondaryIndexDescription
            {
                IndexName = idx.IndexName,
                KeySchema = idx.KeySchema,
                Projection = ToProjection(idx),
                IndexStatus = IndexStatus.ACTIVE,
                IndexSizeBytes = 0,
                ItemCount = 0,
                IndexArn = IndexArn(row.TableName, idx.IndexName),
                ProvisionedThroughput = new ProvisionedThroughputDescription()
            })];
        }

        if (lsiDefs.Count > 0)
        {
            description.LocalSecondaryIndexes = [.. lsiDefs.Select(idx => new LocalSecondaryIndexDescription
            {
                IndexName = idx.IndexName,
                KeySchema = idx.KeySchema,
                Projection = ToProjection(idx),
                IndexSizeBytes = 0,
                ItemCount = 0,
                IndexArn = IndexArn(row.TableName, idx.IndexName)
            })];
        }

        return description;
    }

    private static Projection ToProjection(IndexDefinition idx) =>
        new()
        {
            ProjectionType = idx.ProjectionType,
            NonKeyAttributes = idx.NonKeyAttributes is { Count: > 0 } ? idx.NonKeyAttributes : null
        };

    private static List<KeySchemaElement> DeserializeKeySchema(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        var list = new List<KeySchemaElement>(root.GetArrayLength());
#pragma warning disable IDISP004 // foreach disposes the ArrayEnumerator
        foreach (var e in root.EnumerateArray())
#pragma warning restore IDISP004
        {
            list.Add(new KeySchemaElement
            {
                AttributeName = e.GetProperty("AttributeName").GetString()!,
                KeyType = e.GetProperty("KeyType").GetString()!
            });
        }

        return list;
    }

    private static List<AttributeDefinition> DeserializeAttributeDefinitions(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        var list = new List<AttributeDefinition>(root.GetArrayLength());
#pragma warning disable IDISP004 // foreach disposes the ArrayEnumerator
        foreach (var e in root.EnumerateArray())
#pragma warning restore IDISP004
        {
            list.Add(new AttributeDefinition
            {
                AttributeName = e.GetProperty("AttributeName").GetString()!,
                AttributeType = e.GetProperty("AttributeType").GetString()!
            });
        }

        return list;
    }

    private static ProvisionedThroughput? DeserializeProvisionedThroughput(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        return root.ValueKind is JsonValueKind.Object
            ? new ProvisionedThroughput
            {
                ReadCapacityUnits = CapacityUnits(root, "ReadCapacityUnits"),
                WriteCapacityUnits = CapacityUnits(root, "WriteCapacityUnits")
            }
            : null;
    }

    // A stored value may be null: on-demand imports keep the throughput as sent, and tables created
    // before CreateTable validated throughput may hold one.
    internal static long? CapacityUnits(JsonElement throughput, string name) =>
        throughput.TryGetProperty(name, out var value) && value.ValueKind is JsonValueKind.Number
            ? value.GetInt64()
            : null;

    internal async Task<List<(string TableName, string ItemJson)>> BatchGetItemsAsync(
        List<(string TableName, string Pk, string Sk)> keys,
        double? nowEpoch = null,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var epoch = nowEpoch ?? NowEpoch();
        var results = new List<(string TableName, string ItemJson)>(keys.Count);

        foreach (var (tableName, pk, sk) in keys)
        {
            var itemJson = await connection.QuerySingleOrDefaultAsync<string>(
                "SELECT item_json FROM items WHERE table_name = @tableName AND pk = @pk AND sk = @sk AND (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)",
                new { tableName, pk, sk, nowEpoch = epoch });

            if (itemJson is not null)
                results.Add((tableName, itemJson));
        }

        return results;
    }

    internal async Task BatchWriteItemsAsync(
        List<BatchWriteOperation> operations,
        Dictionary<string, (List<IndexDefinition> Indexes, List<AttributeDefinition> AttrDefs)>? indexInfoByTable,
        CancellationToken cancellationToken = default)
    {
        await BatchUpsertItemsAsync(
            operations.Where(o => o.ItemJson is not null),
            indexInfoByTable,
            cancellationToken);
        await BatchDeleteItemsAsync(
            operations.Where(o => o.ItemJson is null),
            indexInfoByTable,
            cancellationToken);
    }

    private const string BatchWriteUpsert =
        """
        INSERT INTO items (table_name, pk, sk, sk_num, ttl_epoch, item_json)
        VALUES (@TableName, @Pk, @Sk, @SkNum, @TtlEpoch, @ItemJson)
        ON CONFLICT (table_name, pk, sk) DO UPDATE SET item_json = @ItemJson, sk_num = @SkNum, ttl_epoch = @TtlEpoch
        """;

    internal async Task BatchUpsertItemsAsync(
        IEnumerable<BatchWriteOperation> operations,
        Dictionary<string, (List<IndexDefinition> Indexes, List<AttributeDefinition> AttrDefs)>? indexInfoByTable,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // Prepare the upsert once and reuse it for every item — the SQL is invariant, so we compile
        // it a single time and rebind values per row instead of letting each call recompile.
        using var upsert = connection.CreateCommand();
        upsert.Transaction = transaction;
        upsert.CommandText = BatchWriteUpsert;
        var pTableName = AddParameter(upsert, "@TableName");
        var pPk = AddParameter(upsert, "@Pk");
        var pSk = AddParameter(upsert, "@Sk");
        var pSkNum = AddParameter(upsert, "@SkNum");
        var pTtlEpoch = AddParameter(upsert, "@TtlEpoch");
        var pItemJson = AddParameter(upsert, "@ItemJson");
        await upsert.PrepareAsync(cancellationToken);

        foreach (var op in operations)
        {
            var indexInfo = indexInfoByTable is not null
                && indexInfoByTable.TryGetValue(op.TableName, out var info)
                && info.Indexes.Count > 0
                    ? info
                    : ((List<IndexDefinition> Indexes, List<AttributeDefinition> AttrDefs)?)null;

            var oldJson = indexInfo is not null
                ? await connection.QuerySingleOrDefaultAsync<string>(
                    "SELECT item_json FROM items WHERE table_name = @TableName AND pk = @Pk AND sk = @Sk",
                    new { op.TableName, op.Pk, op.Sk },
                    transaction)
                : null;

            pTableName.Value = op.TableName;
            pPk.Value = op.Pk;
            pSk.Value = op.Sk;
            pSkNum.Value = ToDbValue(op.SkNum);
            pTtlEpoch.Value = ToDbValue(op.TtlEpoch);
            pItemJson.Value = op.ItemJson;
            _ = await upsert.ExecuteNonQueryAsync(cancellationToken);

            if (indexInfo is { } ix)
            {
                var newItem = op.ItemJson is not null
                    ? AttributeValueSerializer.Deserialize(op.ItemJson)
                    : null;

                await MaintainIndexesAsync(
                    connection, transaction, op.TableName, op.Pk, op.Sk,
                    ix.Indexes, ix.AttrDefs, newItem, oldJson, op.TtlEpoch);
            }
        }

        await transaction.CommitAsync(cancellationToken);
    }

    private const string BatchWriteDelete =
        "DELETE FROM items WHERE table_name = @TableName AND pk = @Pk AND sk = @Sk";

    internal async Task BatchDeleteItemsAsync(
        IEnumerable<BatchWriteOperation> operations,
        Dictionary<string, (List<IndexDefinition> Indexes, List<AttributeDefinition> AttrDefs)>? indexInfoByTable,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // Prepare the delete once and reuse it for every item, same as the upsert path.
        using var delete = connection.CreateCommand();
        delete.Transaction = transaction;
        delete.CommandText = BatchWriteDelete;
        var pTableName = AddParameter(delete, "@TableName");
        var pPk = AddParameter(delete, "@Pk");
        var pSk = AddParameter(delete, "@Sk");
        await delete.PrepareAsync(cancellationToken);

        foreach (var op in operations)
        {
            var indexInfo = indexInfoByTable is not null
                && indexInfoByTable.TryGetValue(op.TableName, out var info)
                && info.Indexes.Count > 0
                    ? info
                    : ((List<IndexDefinition> Indexes, List<AttributeDefinition> AttrDefs)?)null;

            var oldJson = indexInfo is not null
                ? await connection.QuerySingleOrDefaultAsync<string>(
                    "SELECT item_json FROM items WHERE table_name = @TableName AND pk = @Pk AND sk = @Sk",
                    new { op.TableName, op.Pk, op.Sk },
                    transaction)
                : null;

            pTableName.Value = op.TableName;
            pPk.Value = op.Pk;
            pSk.Value = op.Sk;
            _ = await delete.ExecuteNonQueryAsync(cancellationToken);

            if (indexInfo is { } ix)
            {
                var newItem = op.ItemJson is not null
                    ? AttributeValueSerializer.Deserialize(op.ItemJson)
                    : null;

                await MaintainIndexesAsync(
                    connection, transaction, op.TableName, op.Pk, op.Sk,
                    ix.Indexes, ix.AttrDefs, newItem, oldJson, op.TtlEpoch);
            }
        }

        await transaction.CommitAsync(cancellationToken);
    }

    private static DbParameter AddParameter(DbCommand command, string name)
    {
        var parameter = command.CreateParameter();
        parameter.ParameterName = name;
        _ = command.Parameters.Add(parameter);
        return parameter;
    }

    private static object ToDbValue(double? value) =>
        value is double d ? d : DBNull.Value;

    internal async Task TransactWriteItemsAsync(
        List<TransactWriteOperation> operations,
        Dictionary<string, (List<IndexDefinition> Indexes, List<AttributeDefinition> AttrDefs)>? indexInfoByTable,
        double? nowEpoch = null,
        CancellationToken cancellationToken = default)
    {
        var epoch = nowEpoch ?? NowEpoch();
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        foreach (var op in operations)
        {
            var oldJson = op.IsDelete
                ? await DeleteItemCoreAsync(connection, transaction, op.TableName, op.Pk, op.Sk, epoch)
                : await PutItemCoreAsync(connection, transaction, op.TableName, op.Pk, op.Sk, op.ItemJson!, op.SkNum, op.TtlEpoch, epoch);

            if (indexInfoByTable is not null
                && indexInfoByTable.TryGetValue(op.TableName, out var info)
                && info.Indexes.Count > 0)
            {
                var newItem = op.IsDelete ? null
                    : AttributeValueSerializer.Deserialize(op.ItemJson!);

                await MaintainIndexesAsync(
                    connection, transaction, op.TableName, op.Pk, op.Sk,
                    info.Indexes, info.AttrDefs, newItem, oldJson, op.TtlEpoch);
            }
        }

        await transaction.CommitAsync(cancellationToken);
    }

    // ── Index table management ────────────────────────────────────

    private static readonly ConcurrentDictionary<(string, string), string> IndexTableNameCache = new();

    internal static string IndexTableName(string tableName, string indexName) =>
        IndexTableNameCache.GetOrAdd((tableName, indexName), static k => $"idx_{k.Item1}_{k.Item2}");

    private static readonly ConcurrentDictionary<string, string> TableArnCache = new();

    internal static string TableArn(string tableName) =>
        TableArnCache.GetOrAdd(tableName, static n => $"arn:aws:dynamodb:local:000000000000:table/{n}");

    private static readonly ConcurrentDictionary<(string, string), string> IndexArnCache = new();

    internal static string IndexArn(string tableName, string indexName) =>
        IndexArnCache.GetOrAdd((tableName, indexName), static k => $"arn:aws:dynamodb:local:000000000000:table/{k.Item1}/index/{k.Item2}");

    private static async Task CreateIndexTableAsync(
        DbConnection connection,
        string tableName,
        string indexName,
        DbTransaction? transaction)
    {
        var idxTable = IndexTableName(tableName, indexName);
        _ = await connection.ExecuteAsync(
            $"""
            CREATE TABLE IF NOT EXISTS "{idxTable}" (
                pk          TEXT NOT NULL,
                sk          TEXT NOT NULL DEFAULT '',
                sk_num      REAL,
                table_pk    TEXT NOT NULL,
                table_sk    TEXT NOT NULL DEFAULT '',
                ttl_epoch   REAL,
                item_json   TEXT NOT NULL,
                PRIMARY KEY (pk, sk, table_pk, table_sk)
            )
            """,
            transaction: transaction);

        // CREATE INDEX runs in a separate command because Microsoft.Data.Sqlite
        // prepares every statement in a batch up front; an index DDL prepared
        // alongside the CREATE TABLE that defines its columns fails because the
        // table doesn't exist at prepare time.
        _ = await connection.ExecuteAsync(
            $"""
            CREATE INDEX IF NOT EXISTS "{idxTable}_sk_num"
                ON "{idxTable}" (pk, sk_num)
                WHERE sk_num IS NOT NULL
            """,
            transaction: transaction);
    }

    private static async Task DropIndexTableAsync(
        DbConnection connection,
        string tableName,
        string indexName,
        DbTransaction? transaction)
    {
        var idxTable = IndexTableName(tableName, indexName);
        _ = await connection.ExecuteAsync(
            $"""DROP TABLE IF EXISTS "{idxTable}" """,
            transaction: transaction);
    }

    internal async Task<List<IndexDefinition>> GetIndexDefinitionsAsync(
        string tableName,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        return await GetIndexDefinitionsAsync(connection, tableName, null);
    }

    private static async Task<List<IndexDefinition>> GetIndexDefinitionsAsync(
        DbConnection connection,
        string tableName,
        DbTransaction? transaction)
    {
        var row = await connection.QuerySingleOrDefaultAsync<IndexMetadataRow>(
            """
            SELECT
                global_secondary_indexes_json   AS GlobalSecondaryIndexesJson,
                local_secondary_indexes_json    AS LocalSecondaryIndexesJson
            FROM tables
            WHERE table_name = @tableName
            """,
            new { tableName },
            transaction);

        if (row is null)
            return [];

        var gsis = DeserializeIndexDefinitions(row.GlobalSecondaryIndexesJson);
        var lsis = DeserializeIndexDefinitions(row.LocalSecondaryIndexesJson);
        return [.. gsis, .. lsis];
    }

    internal async Task<KeySchemaInfo?> GetIndexKeySchemaAsync(
        string tableName,
        string indexName,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var row = await connection.QuerySingleOrDefaultAsync<KeySchemaRow>(
            """
            SELECT
                key_schema_json             AS KeySchemaJson,
                attribute_definitions_json   AS AttributeDefinitionsJson
            FROM tables
            WHERE table_name = @tableName
            """,
            new { tableName });

        if (row is null)
            return null;

        var attrDefs = DeserializeAttributeDefinitions(row.AttributeDefinitionsJson);
        var indexes = await GetIndexDefinitionsAsync(connection, tableName, null);
        var indexDef = indexes.FirstOrDefault(i => i.IndexName == indexName);
        return indexDef is null ? null : new KeySchemaInfo(indexDef.KeySchema, attrDefs);
    }

    // ── Index data operations ──────────────────────────────────────

    private static async Task UpsertIndexEntryAsync(
        DbConnection connection,
        DbTransaction transaction,
        string tableName,
        string indexName,
        string indexPk,
        string indexSk,
        double? indexSkNum,
        string tablePk,
        string tableSk,
        string itemJson,
        double? ttlEpoch = null)
    {
        var idxTable = IndexTableName(tableName, indexName);
        _ = await connection.ExecuteAsync(
            $"""
            INSERT INTO "{idxTable}" (pk, sk, sk_num, table_pk, table_sk, ttl_epoch, item_json)
            VALUES (@indexPk, @indexSk, @indexSkNum, @tablePk, @tableSk, @ttlEpoch, @itemJson)
            ON CONFLICT (pk, sk, table_pk, table_sk) DO UPDATE SET item_json = @itemJson, sk_num = @indexSkNum, ttl_epoch = @ttlEpoch
            """,
            new { indexPk, indexSk, indexSkNum, tablePk, tableSk, ttlEpoch, itemJson },
            transaction);
    }

    private static async Task DeleteIndexEntryAsync(
        DbConnection connection,
        DbTransaction transaction,
        string tableName,
        string indexName,
        string tablePk,
        string tableSk)
    {
        var idxTable = IndexTableName(tableName, indexName);
        _ = await connection.ExecuteAsync(
            $"""DELETE FROM "{idxTable}" WHERE table_pk = @tablePk AND table_sk = @tableSk""",
            new { tablePk, tableSk },
            transaction);
    }

    private static async Task MaintainIndexesAsync(
        DbConnection connection,
        DbTransaction transaction,
        string tableName,
        string tablePk,
        string tableSk,
        List<IndexDefinition> indexes,
        List<AttributeDefinition> attributeDefinitions,
        Dictionary<string, AttributeValue>? newItem,
        string? oldItemJson,
        double? ttlEpoch = null)
    {
        foreach (var idx in indexes)
        {
            // Always delete the old entry
            if (oldItemJson is not null)
                await DeleteIndexEntryAsync(connection, transaction, tableName, idx.IndexName, tablePk, tableSk);

            // Insert new entry if item exists and has the required key attributes
            if (newItem is not null)
            {
                var keys = KeyHelper.TryExtractIndexKeys(newItem, idx.KeySchema, attributeDefinitions);
                if (keys is not null)
                {
                    var skNum = ComputeIndexSkNum(keys.Value.Sk, idx.KeySchema, attributeDefinitions);
                    var itemJson = AttributeValueSerializer.Serialize(newItem);
                    await UpsertIndexEntryAsync(
                        connection, transaction, tableName, idx.IndexName,
                        keys.Value.Pk, keys.Value.Sk, skNum, tablePk, tableSk, itemJson, ttlEpoch);
                }
            }
        }
    }

    internal static double? ComputeIndexSkNum(
        string sk,
        List<KeySchemaElement> keySchema,
        List<AttributeDefinition> attributeDefinitions)
    {
        var rangeKey = keySchema.FirstOrDefault(static k => k.KeyType == KeyType.RANGE);
        if (rangeKey is null)
            return null;

        var attrDef = attributeDefinitions.First(a => a.AttributeName == rangeKey.AttributeName);
        return attrDef.AttributeType == ScalarAttributeType.N
            ? double.Parse(sk, CultureInfo.InvariantCulture)
            : null;
    }

    // ── Index query/scan ───────────────────────────────────────────

    internal async Task<List<IndexItemRow>> QueryIndexItemsAsync(
        string tableName,
        string indexName,
        string pkValue,
        string? skWhereSql,
        DynamicParameters? skParams,
        string orderByColumn,
        bool ascending,
        int? limit,
        string? exclusiveStartSk,
        string? exclusiveStartTablePk,
        string? exclusiveStartTableSk,
        double? nowEpoch = null,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var idxTable = IndexTableName(tableName, indexName);
        var parameters = new DynamicParameters();
        parameters.Add("@pk", pkValue);
        parameters.Add("@nowEpoch", nowEpoch ?? NowEpoch());

        if (skParams is not null)
            parameters.AddDynamicParams(skParams);

        var sql = new StringBuilder($"""SELECT pk AS Pk, sk AS Sk, table_pk AS TablePk, table_sk AS TableSk, item_json AS ItemJson FROM "{idxTable}" WHERE pk = @pk AND (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)""");

        if (skWhereSql is not null)
            _ = sql.Append(" AND ").Append(skWhereSql);

        if (exclusiveStartSk is not null)
        {
            var skOp = ascending ? ">" : "<";
            parameters.Add("@esSk", exclusiveStartSk);
            parameters.Add("@esTablePk", exclusiveStartTablePk ?? string.Empty);
            parameters.Add("@esTableSk", exclusiveStartTableSk ?? string.Empty);
            _ = sql.Append(" AND (").Append(orderByColumn).Append(' ').Append(skOp).Append(" @esSk OR (").Append(orderByColumn).Append(" = @esSk AND (table_pk > @esTablePk OR (table_pk = @esTablePk AND table_sk > @esTableSk))))");
        }

        var direction = ascending ? "ASC" : "DESC";
        _ = sql.Append(" ORDER BY ").Append(orderByColumn).Append(' ').Append(direction).Append(", table_pk ").Append(direction).Append(", table_sk ").Append(direction);

        if (limit is not null)
        {
            parameters.Add("@limit", limit.Value);
            _ = sql.Append(" LIMIT @limit");
        }

        return (await connection.QueryAsync<IndexItemRow>(sql.ToString(), parameters)).AsList();
    }

    internal async Task<List<IndexItemRow>> ScanIndexItemsAsync(
        string tableName,
        string indexName,
        int? limit,
        string? exclusiveStartPk,
        string? exclusiveStartSk,
        string? exclusiveStartTablePk,
        string? exclusiveStartTableSk,
        double? nowEpoch = null,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var idxTable = IndexTableName(tableName, indexName);
        var parameters = new DynamicParameters();
        parameters.Add("@nowEpoch", nowEpoch ?? NowEpoch());

        var sql = new StringBuilder($"""SELECT pk AS Pk, sk AS Sk, table_pk AS TablePk, table_sk AS TableSk, item_json AS ItemJson FROM "{idxTable}" WHERE (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)""");

        if (exclusiveStartPk is not null)
        {
            parameters.Add("@esPk", exclusiveStartPk);
            parameters.Add("@esSk", exclusiveStartSk ?? string.Empty);
            parameters.Add("@esTablePk", exclusiveStartTablePk ?? string.Empty);
            parameters.Add("@esTableSk", exclusiveStartTableSk ?? string.Empty);
            _ = sql.Append(" AND (pk > @esPk OR (pk = @esPk AND sk > @esSk) OR (pk = @esPk AND sk = @esSk AND (table_pk > @esTablePk OR (table_pk = @esTablePk AND table_sk > @esTableSk))))");
        }

        _ = sql.Append(" ORDER BY pk, sk, table_pk, table_sk");

        if (limit is not null)
        {
            parameters.Add("@limit", limit.Value);
            _ = sql.Append(" LIMIT @limit");
        }

        return (await connection.QueryAsync<IndexItemRow>(sql.ToString(), parameters)).AsList();
    }

    // ── Update table metadata (for UpdateTableAsync GSI changes) ───

    private static async Task UpdateIndexMetadataInTransactionAsync(
        DbConnection connection,
        DbTransaction transaction,
        string tableName,
        List<IndexDefinition> gsiDefinitions,
        List<AttributeDefinition>? updatedAttrDefs = null)
    {
        var gsiJson = gsiDefinitions.ToJson();

        if (updatedAttrDefs is not null)
        {
            var attrDefsJson = JsonSerializer.Serialize(updatedAttrDefs.Select(static a =>
                new { a.AttributeName, AttributeType = a.AttributeType.Value }).ToList());
            _ = await connection.ExecuteAsync(
                "UPDATE tables SET global_secondary_indexes_json = @gsiJson, attribute_definitions_json = @attrDefsJson WHERE table_name = @tableName",
                new { tableName, gsiJson, attrDefsJson },
                transaction);
        }
        else
        {
            _ = await connection.ExecuteAsync(
                "UPDATE tables SET global_secondary_indexes_json = @gsiJson WHERE table_name = @tableName",
                new { tableName, gsiJson },
                transaction);
        }
    }

    internal async Task<List<ItemRow>> GetAllItemsAsync(
        string tableName,
        CancellationToken cancellationToken = default)
    {
        var nowEpoch = NowEpoch();
        using var connection = await OpenConnectionAsync(cancellationToken);
        return (await connection.QueryAsync<ItemRow>(
            "SELECT pk AS Pk, sk AS Sk, item_json AS ItemJson FROM items WHERE table_name = @tableName AND (ttl_epoch IS NULL OR ttl_epoch >= @nowEpoch)",
            new { tableName, nowEpoch })).AsList();
    }

    // ── Consolidated write+index methods ─────────────────────────

    internal async Task<string?> PutItemWithIndexesAsync(
        string tableName,
        string pk,
        string sk,
        string itemJson,
        double? skNum,
        double? ttlEpoch,
        double nowEpoch,
        List<IndexDefinition> indexes,
        List<AttributeDefinition> attrDefs,
        Dictionary<string, AttributeValue> newItem,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var oldJson = await PutItemCoreAsync(connection, transaction, tableName, pk, sk, itemJson, skNum, ttlEpoch, nowEpoch);
        await MaintainIndexesAsync(connection, transaction, tableName, pk, sk, indexes, attrDefs, newItem, oldJson, ttlEpoch);
        await transaction.CommitAsync(cancellationToken);
        return oldJson;
    }

    internal async Task<string?> DeleteItemWithIndexesAsync(
        string tableName,
        string pk,
        string sk,
        double nowEpoch,
        List<IndexDefinition> indexes,
        List<AttributeDefinition> attrDefs,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var oldJson = await DeleteItemCoreAsync(connection, transaction, tableName, pk, sk, nowEpoch);
        await MaintainIndexesAsync(connection, transaction, tableName, pk, sk, indexes, attrDefs, null, oldJson);
        await transaction.CommitAsync(cancellationToken);
        return oldJson;
    }

    internal async Task CreateGsiWithBackfillAsync(
        string tableName,
        IndexDefinition newIndex,
        List<IndexDefinition> updatedGsiDefs,
        List<AttributeDefinition> attrDefs,
        List<ItemRow> existingItems,
        string? ttlAttributeName,
        List<AttributeDefinition>? updatedAttrDefs,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await CreateIndexTableAsync(connection, tableName, newIndex.IndexName, transaction);
        foreach (var existingRow in existingItems)
        {
            var item = AttributeValueSerializer.Deserialize(existingRow.ItemJson);
            var keys = KeyHelper.TryExtractIndexKeys(item, newIndex.KeySchema, attrDefs);
            if (keys is not null)
            {
                var skNum = ComputeIndexSkNum(keys.Value.Sk, newIndex.KeySchema, attrDefs);
                double? ttlEpoch = ttlAttributeName is not null && TtlEpochParser.TryParse(item, ttlAttributeName, out var epoch) ? epoch : null;
                await UpsertIndexEntryAsync(
                    connection, transaction, tableName, newIndex.IndexName,
                    keys.Value.Pk, keys.Value.Sk, skNum,
                    existingRow.Pk, existingRow.Sk, existingRow.ItemJson, ttlEpoch);
            }
        }

        await UpdateIndexMetadataInTransactionAsync(
            connection, transaction, tableName, updatedGsiDefs, updatedAttrDefs);
        await transaction.CommitAsync(cancellationToken);
        InvalidateMetadata(tableName);
    }

    internal async Task DeleteGsiAsync(
        string tableName,
        string indexName,
        List<IndexDefinition> updatedGsiDefs,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await DropIndexTableAsync(connection, tableName, indexName, transaction);
        await UpdateIndexMetadataInTransactionAsync(
            connection, transaction, tableName, updatedGsiDefs);
        await transaction.CommitAsync(cancellationToken);
        InvalidateMetadata(tableName);
    }

    // ── Index serialization helpers ────────────────────────────────

    private static List<IndexDefinition> DeserializeIndexDefinitions(string json)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        var list = new List<IndexDefinition>(root.GetArrayLength());
#pragma warning disable IDISP004 // foreach disposes the ArrayEnumerator
        foreach (var e in root.EnumerateArray())
        {
            var ksElement = e.GetProperty("KeySchema");
            var keySchema = new List<KeySchemaElement>(ksElement.GetArrayLength());
            foreach (var k in ksElement.EnumerateArray())
            {
                keySchema.Add(new KeySchemaElement
                {
                    AttributeName = k.GetProperty("AttributeName").GetString()!,
                    KeyType = k.GetProperty("KeyType").GetString()!
                });
            }

            List<string>? nonKeyAttrs = null;
            if (e.TryGetProperty("NonKeyAttributes", out var nka) && nka.ValueKind == JsonValueKind.Array)
            {
                nonKeyAttrs = new List<string>(nka.GetArrayLength());
                foreach (var a in nka.EnumerateArray())
                    nonKeyAttrs.Add(a.GetString()!);
            }
#pragma warning restore IDISP004

            list.Add(new IndexDefinition(
                e.GetProperty("IndexName").GetString()!,
                e.TryGetProperty("IsGlobal", out var ig) && ig.GetBoolean(),
                keySchema,
                e.GetProperty("ProjectionType").GetString()!,
                nonKeyAttrs));
        }

        return list;
    }

    // ── TTL cleanup & backfill ──────────────────────────────────────

    // Overridable so a test can fail the sweep while reads still succeed: the client's resilience to
    // a failing sweep is behaviour worth pinning, and it cannot be provoked through real SQLite.
    internal virtual async Task CleanupExpiredItemsAsync(string tableName, CancellationToken cancellationToken = default)
    {
        // Callers await this on the read path, so the sweep's cost is amortised across every read
        // in the window: one call per table per minute does the work, the rest return here.
        var now = DateTime.UtcNow;
        if (lastCleanupByTable.TryGetValue(tableName, out var lastCleanup)
            && (now - lastCleanup).TotalSeconds < 60)
            return;

        lastCleanupByTable[tableName] = now;

        var nowEpoch = NowEpoch();
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        _ = await connection.ExecuteAsync(
            "DELETE FROM items WHERE table_name = @tableName AND ttl_epoch IS NOT NULL AND ttl_epoch < @nowEpoch",
            new { tableName, nowEpoch },
            transaction);

        var indexes = await GetIndexDefinitionsAsync(connection, tableName, transaction);
        foreach (var idx in indexes)
        {
            var idxTable = IndexTableName(tableName, idx.IndexName);
            _ = await connection.ExecuteAsync(
                $"""DELETE FROM "{idxTable}" WHERE ttl_epoch IS NOT NULL AND ttl_epoch < @nowEpoch""",
                new { nowEpoch },
                transaction);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    internal async Task BatchUpdateTtlEpochAsync(string tableName, List<(string Pk, string Sk, double? TtlEpoch)> updates, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        foreach (var (pk, sk, ttlEpoch) in updates)
        {
            _ = await connection.ExecuteAsync(
                "UPDATE items SET ttl_epoch = @ttlEpoch WHERE table_name = @tableName AND pk = @pk AND sk = @sk",
                new { tableName, pk, sk, ttlEpoch },
                transaction);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    internal async Task ClearTtlEpochAsync(string tableName, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        _ = await connection.ExecuteAsync(
            "UPDATE items SET ttl_epoch = NULL WHERE table_name = @tableName",
            new { tableName },
            transaction);

        var indexes = await GetIndexDefinitionsAsync(connection, tableName, transaction);
        foreach (var idx in indexes)
        {
            var idxTable = IndexTableName(tableName, idx.IndexName);
            _ = await connection.ExecuteAsync(
                $"""UPDATE "{idxTable}" SET ttl_epoch = NULL""",
                transaction: transaction);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    internal async Task BackfillIndexTtlEpochAsync(string tableName, string indexName, string ttlAttributeName, CancellationToken cancellationToken = default)
    {
        var idxTable = IndexTableName(tableName, indexName);
        using var connection = await OpenConnectionAsync(cancellationToken);

        var rows = (await connection.QueryAsync<IndexItemRow>(
            $"""SELECT pk AS Pk, sk AS Sk, table_pk AS TablePk, table_sk AS TableSk, item_json AS ItemJson FROM "{idxTable}" """))
            .AsList();

        using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        foreach (var row in rows)
        {
            var item = AttributeValueSerializer.Deserialize(row.ItemJson);
            double? ttlEpoch = TtlEpochParser.TryParse(item, ttlAttributeName, out var epoch) ? epoch : null;
            _ = await connection.ExecuteAsync(
                $"""UPDATE "{idxTable}" SET ttl_epoch = @ttlEpoch WHERE pk = @Pk AND sk = @Sk AND table_pk = @TablePk AND table_sk = @TableSk""",
                new { ttlEpoch, row.Pk, row.Sk, row.TablePk, row.TableSk },
                transaction);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    internal sealed record TransferStart(string Arn, string StartTime, bool IsReplay);

    private sealed record TransferReplay(string Arn, string StartTime, string RequestHash);

    private async Task<TransferStart> StartTransferAsync(
        string operation, string? clientToken, string requestHash, string arn,
        Func<DbConnection, DbTransaction, string, Task> create,
        CancellationToken cancellationToken)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        // SQLite's immediate transaction serializes lookup and creation across connections and clients.
        using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var now = DateTime.UtcNow;

        if (!string.IsNullOrEmpty(clientToken))
        {
            var cutoff = now.AddHours(-8).ToString("O", CultureInfo.InvariantCulture);
            // Unfinished transfers may be orphaned, so their replay window starts when they do.
            var prior = await connection.QuerySingleOrDefaultAsync<TransferReplay>(
                """
                SELECT t.operation_arn AS Arn,
                       COALESCE(e.start_time, i.start_time) AS StartTime,
                       t.request_hash AS RequestHash
                FROM transfer_tokens t
                LEFT JOIN exports e ON t.operation = 'export' AND e.export_arn = t.operation_arn
                LEFT JOIN imports i ON t.operation = 'import' AND i.import_arn = t.operation_arn
                WHERE t.operation = @operation AND t.client_token = @clientToken
                  AND (e.export_arn IS NOT NULL OR i.import_arn IS NOT NULL)
                  AND COALESCE(e.end_time, i.end_time, e.start_time, i.start_time) > @cutoff
                """,
                new { operation, clientToken, cutoff }, transaction);
            if (prior is not null)
            {
                if (prior.RequestHash != requestHash)
                {
                    const string message = "The client token was already used with different parameters.";
                    throw operation == "export"
                        ? new ExportConflictException(message)
                        : new IdempotentParameterMismatchException(message);
                }

                return new TransferStart(prior.Arn, prior.StartTime, IsReplay: true);
            }
        }

        var startTime = now.ToString("O", CultureInfo.InvariantCulture);
        await create(connection, transaction, startTime);
        if (!string.IsNullOrEmpty(clientToken))
        {
            _ = await connection.ExecuteAsync(
                """
                INSERT INTO transfer_tokens (operation, client_token, request_hash, operation_arn)
                VALUES (@operation, @clientToken, @requestHash, @arn)
                ON CONFLICT (operation, client_token)
                DO UPDATE SET request_hash = excluded.request_hash, operation_arn = excluded.operation_arn
                """,
                new { operation, clientToken, requestHash, arn }, transaction);
        }

        await transaction.CommitAsync(cancellationToken);
        return new TransferStart(arn, startTime, IsReplay: false);
    }

    // ── Export CRUD ─────────────────────────────────────────────────

    internal Task<TransferStart> StartExportAsync(
        string exportArn, string tableName, string format, string bucket, string prefix,
        string? clientToken, string requestHash, CancellationToken cancellationToken) =>
        StartTransferAsync("export", clientToken, requestHash, exportArn,
            async (connection, transaction, startTime) =>
            {
                if (await connection.ExecuteScalarAsync<int>(
                    "SELECT COUNT(1) FROM tables WHERE table_name = @tableName",
                    new { tableName }, transaction) == 0)
                    throw Validation.TableNotFound(tableName);
                _ = await InsertExportRecordAsync(connection, transaction, exportArn, tableName,
                    format, bucket, prefix, startTime, clientToken);
            }, cancellationToken);

    internal async Task CreateExportRecordAsync(
        string exportArn, string tableName, string format,
        string bucket, string prefix, string startTime, string? clientToken,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        _ = await InsertExportRecordAsync(connection, null, exportArn, tableName, format, bucket, prefix, startTime, clientToken);
    }

    private static Task<int> InsertExportRecordAsync(
        DbConnection connection, DbTransaction? transaction,
        string exportArn, string tableName, string format, string bucket, string prefix, string startTime, string? clientToken) =>
        connection.ExecuteAsync(
            """
            INSERT INTO exports (export_arn, table_name, export_format, s3_bucket, s3_prefix, start_time, client_token)
            VALUES (@exportArn, @tableName, @format, @bucket, @prefix, @startTime, @clientToken)
            """,
            new { exportArn, tableName, format, bucket, prefix, startTime, clientToken }, transaction);

    internal async Task UpdateExportStatusAsync(
        string exportArn, string status, string? endTime,
        string? manifest, long? itemCount, long? billedSize,
        string? failureCode, string? failureMessage,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        _ = await connection.ExecuteAsync(
            """
            UPDATE exports SET
                status = @status, end_time = @endTime,
                export_manifest = @manifest, item_count = @itemCount, billed_size = @billedSize,
                failure_code = @failureCode, failure_message = @failureMessage
            WHERE export_arn = @exportArn
            """,
            new { exportArn, status, endTime, manifest, itemCount, billedSize, failureCode, failureMessage });
    }

    internal async Task<ExportRow?> GetExportRecordAsync(string exportArn, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        return await connection.QuerySingleOrDefaultAsync<ExportRow>(
            """
            SELECT
                export_arn      AS ExportArn,
                table_name      AS TableName,
                status          AS Status,
                export_format   AS ExportFormat,
                s3_bucket       AS S3Bucket,
                s3_prefix       AS S3Prefix,
                export_manifest AS ExportManifest,
                item_count      AS ItemCount,
                billed_size     AS BilledSize,
                start_time      AS StartTime,
                end_time        AS EndTime,
                failure_code    AS FailureCode,
                failure_message AS FailureMessage,
                client_token    AS ClientToken
            FROM exports
            WHERE export_arn = @exportArn
            """,
            new { exportArn });
    }

    internal async Task<List<ExportSummaryRow>> ListExportRecordsAsync(
        string? tableArn, int? maxResults, string? nextToken,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var parameters = new DynamicParameters();
        var sql = new StringBuilder("SELECT export_arn AS ExportArn, status AS Status FROM exports");
        var conditions = new List<string>();

        if (tableArn is not null)
        {
            var tableName = ExtractTableNameFromArn(tableArn);
            parameters.Add("@tableName", tableName);
            conditions.Add("table_name = @tableName");
        }

        if (nextToken is not null)
        {
            parameters.Add("@nextToken", nextToken);
            // Keyset cursor over the same total order the query sorts by. start_time alone is not
            // unique, so a cursor on it skips every record sharing the token's timestamp; export_arn
            // is the primary key, which makes (start_time, export_arn) unique and the paging
            // exactly-once regardless of ties. The row-value comparison is lexicographic, so it
            // descends in step with the ORDER BY below.
            conditions.Add(
                "(start_time, export_arn) < (SELECT start_time, export_arn FROM exports WHERE export_arn = @nextToken)");
        }

        if (conditions.Count > 0)
            _ = sql.Append(" WHERE ").Append(string.Join(" AND ", conditions));

        _ = sql.Append(" ORDER BY start_time DESC, export_arn DESC");

        if (maxResults is not null)
        {
            // One more than asked for, so the caller can tell a full page that ends the listing from
            // one with more behind it and emit NextToken only in the second case.
            parameters.Add("@limit", maxResults.Value + 1);
            _ = sql.Append(" LIMIT @limit");
        }

        return (await connection.QueryAsync<ExportSummaryRow>(sql.ToString(), parameters)).AsList();
    }

    // ── Import CRUD ─────────────────────────────────────────────────

    internal async Task<TransferStart> StartImportAsync(
        string importArn, string tableName, string format, string compression, string bucket, string prefix,
        TableCreationParameters tableDefinition, List<IndexDefinition>? gsiDefinitions,
        ProvisionedThroughput? provisionedThroughput, string? clientToken, string requestHash,
        CancellationToken cancellationToken)
    {
        var tableCreationJson = tableDefinition.ToJson();
        var start = await StartTransferAsync("import", clientToken, requestHash, importArn,
            async (connection, transaction, startTime) =>
            {
                await CreateTableCoreAsync(connection, transaction, tableName, tableDefinition.KeySchema,
                    tableDefinition.AttributeDefinitions, provisionedThroughput, gsiDefinitions, null);
                await CreateImportRecordAsync(connection, transaction, importArn, tableName, format, compression,
                    bucket, prefix, tableCreationJson, startTime, clientToken);
            }, cancellationToken);
        if (!start.IsReplay)
            InvalidateMetadata(tableName);
        return start;
    }

    // Overridable so a test can fail recording an import and verify the table is rolled back.
    internal virtual Task CreateImportRecordAsync(
        DbConnection connection, DbTransaction transaction,
        string importArn, string tableName, string format, string compression,
        string bucket, string prefix, string tableCreationJson, string startTime, string? clientToken) =>
        connection.ExecuteAsync(
            """
            INSERT INTO imports (import_arn, table_name, input_format, input_compression, s3_bucket, s3_key_prefix, table_creation_json, start_time, client_token)
            VALUES (@importArn, @tableName, @format, @compression, @bucket, @prefix, @tableCreationJson, @startTime, @clientToken)
            """,
            new { importArn, tableName, format, compression, bucket, prefix, tableCreationJson, startTime, clientToken },
            transaction);

    internal async Task UpdateImportStatusAsync(
        string importArn, string status, string? endTime,
        long? importedCount, long? processedCount, long? processedBytes, long? errorCount,
        string? failureCode, string? failureMessage,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        _ = await connection.ExecuteAsync(
            """
            UPDATE imports SET
                status = @status, end_time = @endTime,
                imported_count = @importedCount, processed_count = @processedCount,
                processed_bytes = @processedBytes, error_count = @errorCount,
                failure_code = @failureCode, failure_message = @failureMessage
            WHERE import_arn = @importArn
            """,
            new { importArn, status, endTime, importedCount, processedCount, processedBytes, errorCount, failureCode, failureMessage });
    }

    internal async Task<ImportRow?> GetImportRecordAsync(string importArn, CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        return await connection.QuerySingleOrDefaultAsync<ImportRow>(
            """
            SELECT
                import_arn          AS ImportArn,
                table_name          AS TableName,
                status              AS Status,
                input_format        AS InputFormat,
                input_compression   AS InputCompression,
                s3_bucket           AS S3Bucket,
                s3_key_prefix       AS S3KeyPrefix,
                table_creation_json AS TableCreationJson,
                imported_count      AS ImportedCount,
                processed_count     AS ProcessedCount,
                processed_bytes     AS ProcessedBytes,
                error_count         AS ErrorCount,
                start_time          AS StartTime,
                end_time            AS EndTime,
                failure_code        AS FailureCode,
                failure_message     AS FailureMessage,
                client_token        AS ClientToken
            FROM imports
            WHERE import_arn = @importArn
            """,
            new { importArn });
    }

    internal async Task<List<ImportSummaryRow>> ListImportRecordsAsync(
        string? tableArn, int? pageSize, string? nextToken,
        CancellationToken cancellationToken = default)
    {
        using var connection = await OpenConnectionAsync(cancellationToken);
        var parameters = new DynamicParameters();
        var sql = new StringBuilder("SELECT import_arn AS ImportArn, table_name AS TableName, status AS Status, s3_bucket AS S3Bucket, s3_key_prefix AS S3KeyPrefix, input_format AS InputFormat, start_time AS StartTime, end_time AS EndTime FROM imports");
        var conditions = new List<string>();

        if (tableArn is not null)
        {
            var tableName = ExtractTableNameFromArn(tableArn);
            parameters.Add("@tableName", tableName);
            conditions.Add("table_name = @tableName");
        }

        if (nextToken is not null)
        {
            parameters.Add("@nextToken", nextToken);
            // Keyset cursor over the same total order the query sorts by. start_time alone is not
            // unique, so a cursor on it skips every record sharing the token's timestamp; import_arn
            // is the primary key, which makes (start_time, import_arn) unique and the paging
            // exactly-once regardless of ties. The row-value comparison is lexicographic, so it
            // descends in step with the ORDER BY below.
            conditions.Add(
                "(start_time, import_arn) < (SELECT start_time, import_arn FROM imports WHERE import_arn = @nextToken)");
        }

        if (conditions.Count > 0)
            _ = sql.Append(" WHERE ").Append(string.Join(" AND ", conditions));

        _ = sql.Append(" ORDER BY start_time DESC, import_arn DESC");

        if (pageSize is not null)
        {
            // One more than asked for, so the caller can tell a full page that ends the listing from
            // one with more behind it and emit NextToken only in the second case.
            parameters.Add("@limit", pageSize.Value + 1);
            _ = sql.Append(" LIMIT @limit");
        }

        return (await connection.QueryAsync<ImportSummaryRow>(sql.ToString(), parameters)).AsList();
    }

    public virtual void Dispose() { }
}
