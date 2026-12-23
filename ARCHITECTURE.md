# Architecture

DynamoDbLite is one .NET library. It implements the AWS SDK's `IAmazonDynamoDB` interface over a SQLite database in the calling process, so code written for DynamoDB runs without a server. The [README](README.md) introduces it, the [wiki](https://github.com/msl-armory/DynamoDbLite/wiki) documents its behavior, and [docs/decisions](docs/decisions/) records why it works this way.

## A request's path

1. `DynamoDbClient` receives the SDK request and validates it. It is a partial class with one file per family of operations, such as `DynamoDbClient.Query.cs`.
2. The expression engine parses any expression in the request.
3. A `SqliteStore` runs the SQL, through Dapper, on a connection opened for that operation.
4. The client maps the rows to the SDK's response type.

## Parts

- **`DynamoDbClient`**: the public client. `DynamoDbClient.Unsupported.cs` holds the operations that are out of scope, which throw `NotSupportedException`.
- **`Expressions/`**: the expression engine, built on Superpower. A tokenizer feeds parsers that produce a syntax tree. Evaluators apply condition, projection and update expressions to items, and `KeyConditionSqlBuilder` turns a key condition into SQL.
- **`SqliteStores/`**: the abstract `SqliteStore` holds the schema and the SQL. It has two sealed implementations, `InMemorySqliteStore` and `FileSqliteStore`, and the connection string selects between them.
- **`Paginators/`**: the SDK's paginators over the paged operations.
- **`Serialization/`**: the JSON forms of table and index definitions.

## Storage

Every table's items share one `items` table keyed by table name, partition key and sort key, with the item's body as DynamoDB JSON. Each secondary index has a SQLite table of its own, updated in the same transaction as the item. [Storage architecture](https://github.com/msl-armory/DynamoDbLite/wiki/Storage-Architecture) gives the schema column by column.

## Tests

- `tests/DynamoDbLite.Tests` covers the library, and holds the coverage floor.
- `tests/DynamoDbLite.Parity.Tests` runs the same tests against DynamoDbLite and DynamoDB Local, which it starts in a container.

## Design decisions

- **[A connection per operation](docs/decisions/sqlite-lifetime.md).** Only the in-memory store holds one open, because SQLite discards a shared in-memory database when its last connection closes.
- **[No in-process lock](docs/decisions/in-memory-needs-no-app-lock.md).** SQLite and its driver serialize writers. A file-backed store can turn on write-ahead logging so that readers proceed alongside a writer.
- **[No background work](docs/decisions/no-background-work.md).** Export, import and the TTL sweep finish inside the call that starts them. Reads filter out expired items, so correctness never depends on the sweep.
- **[Out-of-scope operations throw](docs/decisions/not-supported-exception-for-out-of-scope.md).** Backups, global tables, PartiQL and [others](docs/decisions/out-of-scope-operations.md) have no useful meaning in a local, embedded database.
