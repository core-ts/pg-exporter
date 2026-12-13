# pg-exporter

A small PostgreSQL export library for streaming query results, optionally mapping database column names to application property names, formatting each record, and sending the formatted output to an injected writer.

`pg-exporter` is an export execution component. It does not prescribe a file format or own the application's query, writer, or connection-pool lifecycle. Applications compose those responsibilities through callbacks or small interfaces.

## 1. Responsibilities

The library provides:

- **Streaming query execution** using `pg-query-stream` and a `pg.Pool`.
- **Query construction integration** through a callback or `QueryBuilder`.
- **Optional result-key mapping** based on an `Attributes` definition.
- **Record formatting integration** through a callback or `Formatter<T>`.
- **Output integration** through writer callbacks or the `FileWriter` interface.
- **Progress logging** after a configurable number of processed records.
- **Small SQL helpers** for PostgreSQL positional parameters and simple `SELECT` statements.

The library does not itself:

- Define CSV, JSON, Excel, or another output format.
- Create or choose an output file.
- Add CSV headers, delimiters, quoting, escaping, or line endings.
- Define application-specific filters, sorting, pagination, or other query conditions.
- Convert PostgreSQL values into application-specific types.
- Create, close, or otherwise manage the lifecycle of the supplied `Pool`.
- Implement retry, transaction, cancellation, or resumable-export behavior.

## 2. Export flow

Both `Exporter<T>` and `ExportService<T>` follow the same flow:

```mermaid
flowchart TD
    A["Application calls export(ctx)"] --> B[Build SQL Statement]
    B --> C[Create QueryStream]
    C --> D[Submit stream query to pg.Pool]
    D --> E[Read rows with for-await]
    E --> F{Attribute mapping available?}
    F -- Yes --> G[Map database keys to application keys]
    F -- No --> H[Use database row as received]
    G --> I[Format one record]
    H --> I
    I --> J[Write formatted chunk]
    J --> K{Progress threshold reached?}
    K -- Yes --> L[Log progress]
    K -- No --> M{More rows?}
    L --> M
    M -- Yes --> E
    M -- No --> N[End writer]
    N --> O[Return processed record count]
```

The query is consumed incrementally with asynchronous iteration. The implementation does not first collect all result rows into an array.

## 3. Public API

### 3.1 `Exporter<T>` — callback-based API

`Exporter<T>` receives individual functions for query construction, formatting, writing, and ending the output.

```ts
export class Exporter<T> {
  constructor(
    protected pool: Pool,
    protected filename: string,
    protected buildQuery: (ctx?: any) => Promise<Statement>,
    protected format: (row: T) => string,
    protected write: (chunk: string) => boolean,
    protected end: (cb?: () => void) => void,
    protected attributes?: Attributes,
    protected logInfo?: (msg: string, m?: SimpleMap) => void,
    protected progressSize: number = 10000,
  );

  map?: StringMap;
  async export(ctx?: any): Promise<number>;
}
```

Constructor arguments, in order:

| Argument | Meaning |
|---|---|
| `pool` | PostgreSQL connection pool used to execute the stream query. |
| `filename` | File name included in progress messages. The class does not open or write to this file itself. |
| `buildQuery` | Asynchronous function that returns the SQL text and optional parameters. Receives the optional export context. |
| `format` | Converts one result record to a string chunk. |
| `write` | Receives each formatted chunk. Its Boolean return value is not used by the implementation. |
| `end` | Ends the output after successful iteration. |
| `attributes` | Optional mapping definition used to map database result keys. |
| `logInfo` | Optional progress logger. |
| `progressSize` | Number of records between progress messages; defaults to `10000`. |

Example:

```ts
const exporter = new Exporter<ExportUser>(
  pool,
  filename,
  async (ctx) => ({
    query: "select id, username, email from export_users",
    params: [],
  }),
  (user) => `${user.id},${user.username ?? ""},${user.email ?? ""}\n`,
  (chunk) => output.write(chunk),
  () => output.end(),
  undefined,
  (message) => logger.info(message),
);

const count = await exporter.export();
```

The example formatter is illustrative only. It does not implement CSV escaping and should not be treated as a complete CSV serializer.

### 3.2 `ExportService<T>` — interface-based API

`ExportService<T>` packages the same responsibilities into interfaces. Use this style when the application already has query-builder, formatter, and writer objects.

```ts
export interface QueryBuilder {
  build(ctx?: any): Promise<Statement>;
}

export interface Formatter<T> {
  format: (row: T) => string;
}

export interface FileWriter {
  write(chunk: string): boolean;
  end(cb?: () => void): void;
}

export class ExportService<T> {
  constructor(
    protected pool: Pool,
    protected filename: string,
    protected queryBuilder: QueryBuilder,
    protected formatter: Formatter<T>,
    protected writer: FileWriter,
    protected attributes?: Attributes,
    protected logInfo?: (msg: string, m?: SimpleMap) => void,
    protected progressSize: number = 10000,
  );

  map?: StringMap;
  async export(ctx?: any): Promise<number>;
}
```

Example:

```ts
const queryBuilder: QueryBuilder = {
  async build(ctx) {
    return {
      query: "select id, username, email from export_users",
      params: [],
    };
  },
};

const formatter: Formatter<ExportUser> = {
  format(user) {
    return `${user.id},${user.username ?? ""},${user.email ?? ""}\n`;
  },
};

const writer: FileWriter = {
  write(chunk) {
    return output.write(chunk);
  },
  end() {
    output.end();
  },
};

const exporter = new ExportService<ExportUser>(
  pool,
  filename,
  queryBuilder,
  formatter,
  writer,
  attributes,
  (message) => logger.info(message),
);

const count = await exporter.export();
```

`Exporter<T>` and `ExportService<T>` duplicate the streaming and mapping logic. They are alternative construction styles, not separate export engines.

## 4. Query and statement types

### `Statement`

```ts
export interface Statement {
  query: string;
  params?: any[];
}
```

- `query` contains the SQL statement.
- `params` contains the positional parameter values passed to `QueryStream`.
- The library does not construct application-specific `WHERE`, `ORDER BY`, or pagination clauses. The supplied query builder is responsible for the complete statement.

### `QueryBuilder`

```ts
export interface QueryBuilder {
  build(ctx?: any): Promise<Statement>;
}
```

The optional `ctx` is passed through from `export(ctx)`. The library does not interpret the context; the query builder defines its meaning.

### `param(i)`

```ts
export function param(i: number): string {
  return "$" + i;
}
```

Returns a PostgreSQL positional placeholder such as `param(1) === "$1"`. It does not add a value to `Statement.params`, validate the index, or execute a query.

## 5. Attribute definitions and column mapping

### Types

```ts
export interface Attribute {
  name?: string;
  column?: string;
}

export interface Attributes {
  [key: string]: Attribute;
}

export interface StringMap {
  [key: string]: string;
}
```

An `Attributes` object is keyed by the application-side property name. `column` optionally specifies the database column name; when omitted, the property key is used as the column name.

For example:

```ts
const attributes: Attributes = {
  id: {},
  username: {},
  email: {},
  createdDate: {},
};
```

For `createdDate`, the helper functions lowercase the SQL column spelling to `createddate`. `buildMap` creates a reverse mapping from the returned database key (`createddate`) to the application property (`createdDate`).

### `buildMap(attrs)`

```ts
export function buildMap(attrs: Attributes): StringMap | undefined;
```

Behavior:

1. Iterates over the keys in `attrs`.
2. Assigns each `Attribute.name` to its corresponding key. This mutates the supplied attribute objects.
3. Uses `attr.column` when it is truthy; otherwise uses the attribute key.
4. Lowercases that database field name.
5. Adds a mapping from the lowercased field name to the application-side key only when the two strings differ.
6. Returns `undefined` when no mapping is needed; otherwise returns the mapping object.

Example:

```ts
const attributes: Attributes = {
  id: {},
  createdDate: {},
};

const map = buildMap(attributes);
// Result: { createddate: "createdDate" }
```

The `id` field needs no mapping because its lowercased database field name is already `id`.

### `mapOne<T>(results, map?)`

```ts
export function mapOne<T>(results: any, m?: StringMap): T;
```

Maps keys in one database result object:

- If no map is provided, or the map has no keys, the original result object is returned.
- Otherwise, a new object is created.
- For every key in the result, the mapped name is used when present; otherwise the original key is retained.
- Values are copied unchanged. No value conversion, validation, defaulting, or nested-object mapping is performed.

The generic `T` is a TypeScript typing aid; `mapOne` does not validate that the returned object actually conforms to `T`.

### `select(table, attrs)`

```ts
export function select(table: string, attrs: Attributes): string;
```

Builds a basic SQL statement of the form:

```sql
select column1,column2,column3 from table_name
```

It uses the attribute keys as the selected columns unless `column` is provided, and lowercases every selected column name. It also assigns `attr.name = key` while iterating, mutating the supplied attribute objects.

Example:

```ts
const attributes: Attributes = {
  id: {},
  username: {},
  createdDate: {},
};

const sql = select("export_users", attributes);
// select id,username,createddate from export_users
```

This is a deliberately simple SQL string helper. It does not quote or escape table and column identifiers, add aliases, add filters, or bind values. Supply trusted, application-defined identifiers; do not use untrusted input as a table or column name. Use `Statement.params` for values in parameterized queries.

## 6. PostgreSQL row naming and case behavior

PostgreSQL folds unquoted identifiers to lowercase. The implementation also lowercases selected column names in `select()` and mapping keys in `buildMap()`.

For a schema such as:

```sql
create table export_users (
  id varchar(45) not null,
  username varchar(45),
  email varchar(45),
  phone varchar(45),
  status varchar(45),
  createdDate timestamptz,
  primary key (id)
);
```

The unquoted column declaration `createdDate` is stored by PostgreSQL as `createddate`. A TypeScript model may still use `createdDate`; the `Attributes` mapping bridges that naming difference.

```ts
interface ExportUser {
  id: string;
  username: string | null;
  email: string | null;
  phone: string | null;
  status: string | null;
  createdDate: Date | null;
}

const attributes: Attributes = {
  id: {},
  username: {},
  email: {},
  phone: {},
  status: {},
  createdDate: {},
};
```

With these attributes, `select("export_users", attributes)` selects `createddate`, and the map changes the result key from `createddate` to `createdDate` before formatting.

Important: the example model above reflects the supplied SQL schema's nullability and types. `pg-exporter` itself does not derive or enforce this model. PostgreSQL value types are passed through as received from the driver.

## 7. Formatting and writing

### Formatting

Both APIs expect the formatter to turn exactly one row into one string chunk:

- `Exporter<T>` receives `(row: T) => string`.
- `ExportService<T>` receives an object implementing `Formatter<T>`.

The library treats the returned string as opaque content. It does not inspect or alter the content.

### Writing

Both APIs use the writer's `write(chunk)` method for every formatted record, followed by `end()` after successful iteration.

The `write` method returns a Boolean, matching common stream-writer conventions, but the current implementation ignores that value. It does not pause or resume the query stream based on writer backpressure.

The library does not wait for the optional `end` callback. `export()` calls `end()` and then returns the number of rows processed. Therefore, the returned count indicates records formatted and passed to `write`, not necessarily that the underlying output has fully flushed to durable storage.

## 8. Progress logging and return value

Both constructors accept:

```ts
logInfo?: (msg: string, m?: SimpleMap) => void;
progressSize: number = 10000;
```

After each `progressSize` records, the implementation calls:

```ts
logInfo(`Progress: ${count} records processed of file '${filename}'`);
```

Details:

- The default reporting interval is 10,000 records.
- `filename` is used in the progress message; the exporter does not open the file.
- Only the message argument is supplied. The optional `SimpleMap` metadata argument is not used by the exporter.
- There is no separate final progress message for a trailing partial interval.
- `export(ctx)` resolves to the total number of rows processed after the writer's `end()` method has been called.

`SimpleMap` is:

```ts
export interface SimpleMap {
  [key: string]: string | number | boolean | Date;
}
```

## 9. Other exported types

The source also exports the following types:

```ts
export type DataType =
  | "ObjectId"
  | "date"
  | "datetime"
  | "time"
  | "boolean"
  | "number"
  | "integer"
  | "string"
  | "text"
  | "object"
  | "array"
  | "binary"
  | "primitives"
  | "booleans"
  | "numbers"
  | "integers"
  | "strings"
  | "dates"
  | "datetimes"
  | "times";

export interface SimpleMap {
  [key: string]: string | number | boolean | Date;
}

export interface Formatter<T> {
  format: (row: T) => string;
}

export interface FileWriter {
  write(chunk: string): boolean;
  end(cb?: () => void): void;
}
```

`DataType` is an exported type union, but it is not referenced by the implementation shown here. It does not drive mapping, conversion, formatting, or SQL generation in this library.

## 10. Resource ownership and error behavior

The supplied `Pool` is used to execute the query stream. The source contains commented-out calls to `pool.connect()` and `pool.end()`; the active implementation does not explicitly acquire or close a pool client and does not close the pool.

The application is responsible for managing the pool lifecycle.

The current `export()` implementations call the writer's `end()` only after the asynchronous row iteration completes normally. There is no `try/finally` block to guarantee writer cleanup when query construction, streaming, mapping, formatting, or writing throws. The error propagates from the asynchronous `export()` call; the implementation does not add retry or recovery handling.

## 11. Implementation constraints to preserve

When extending or using this library, account for the following behavior in the supplied implementation:

1. **Streaming, not buffering:** process rows one at a time with asynchronous iteration; do not collect the complete result set in memory.
2. **Injected responsibilities:** keep query construction, output formatting, and output writing outside the export engine.
3. **Optional mapping:** when attributes are omitted or `buildMap` returns `undefined`, format the database row as received.
4. **No implicit conversion:** mapping changes property names only; it does not convert dates, numbers, booleans, nulls, or nested values.
5. **Writer return value:** `write()`'s Boolean result is currently ignored. Do not assume that backpressure is handled.
6. **Pool ownership:** do not close a caller-owned pool as part of an export.
7. **Progress interval:** progress is reported in record-count intervals, with a default of 10,000.
8. **Output completion:** the current implementation invokes `end()` but does not await its callback or a writer-finished event.
9. **Identifier handling:** `select()` lowercases identifiers and does not quote them. It is not a general-purpose SQL query builder.
10. **Parallel API styles:** keep the callback-based and interface-based APIs behaviorally consistent if changing their shared export logic.

## 12. Guidance for AI coding agents

When generating a new feature or modifying this library:

- Read the existing exported interfaces and class constructors before changing public APIs.
- Preserve the distinction between the callback-based `Exporter<T>` and interface-based `ExportService<T>` unless the requested change explicitly requires an API redesign.
- Keep database query construction separate from row formatting and output writing.
- Preserve incremental row processing; avoid designs that load the full query result into an array.
- Treat `Attributes` as a property-name/column-name mapping definition, not a schema validator or type-conversion configuration.
- Do not assume `DataType` is used by the current implementation.
- Do not claim that CSV serialization, file creation, backpressure handling, pool cleanup, retries, or flush waiting are provided by the current code.
- If implementing one behavior in both exporter classes, update both paths or extract a shared internal implementation without changing their public contracts unintentionally.
- Match the existing TypeScript style: explicit interfaces, generic class parameters, constructor dependency injection, small exported helper functions, and straightforward control flow.
- When changing error handling or stream lifecycle behavior, document the changed contract and consider both the query stream and output writer lifecycle.

## 13. Source-level caveats

The following are observations about the supplied source, not additional features:

- `write()` returning `false` does not affect iteration; writer backpressure is not handled.
- `end()` is not awaited, so completion of `export()` is not proof that the output has finished flushing.
- `end()` is not protected by `finally`; it is skipped when an error interrupts export processing.
- `progressSize` is not validated. A positive integer is the sensible configuration; zero or negative values do not have a documented or guarded behavior in the implementation.
- `buildMap()` and `select()` mutate each supplied `Attribute` by assigning its `name` property.
- `buildMap()` lowercases the selected database field name. It does not support preserving a case-sensitive quoted PostgreSQL identifier through this helper.
- `select()` interpolates table and column identifiers directly into SQL. It is intended for trusted identifiers, not user-provided strings.
- `mapOne()` copies only keys present in the database result and does not add missing application properties.
- `DataType` is currently declarative only in the supplied source.

These caveats should be considered before adding production guarantees or describing the library's behavior in downstream project documentation.

## License

MIT License.

# pg-exporter

**High-performance PostgreSQL export framework for TypeScript.**

`pg-exporter` streams data directly from PostgreSQL and exports it to text-based formats such as **CSV** and **fixed-length records**. It is designed for large datasets, scheduled exports, reporting, ETL pipelines, banking files, and enterprise data integration.

Instead of loading all rows into memory, `pg-exporter` processes records one at a time using PostgreSQL streaming, making it suitable for exporting millions of rows efficiently.

### Examples:
- [postgres-export-sample](https://github.com/typescript-sample/postgres-export-sample): export data from PostgreSQL to CSV.

---

# Features

* PostgreSQL streaming export
* Constant memory usage
* Schema-based field mapping
* Pluggable query builders
* Pluggable formatters
* Pluggable writers
* Progress logging
* Generic TypeScript APIs
* Functional and object-oriented APIs
* Built for enterprise batch processing

---

# Why pg-exporter?

Exporting large datasets usually requires solving several independent problems:

* Building SQL queries
* Reading rows efficiently
* Mapping database columns
* Formatting records
* Writing output files

`pg-exporter` separates these responsibilities into reusable components.

```text
 Query Builder
       │
       ▼
PostgreSQL Stream
       │
       ▼
 Field Mapping
       │
       ▼
   Formatter
       │
       ▼
    Writer
       │
       ▼
  Output File
```

Each component has a single responsibility, making export pipelines easier to understand, test, and maintain.

---

# Architecture

```text
        PostgreSQL
             │
             ▼
       QueryBuilder
             │
             ▼
     PostgreSQL Stream
             │
   Optional Field Mapping
             │
             ▼
         Formatter
             │
             ▼
           Writer
             │
             ▼
       Exported File
```

The exporter orchestrates the pipeline while each component focuses on one task:

* **QueryBuilder** builds SQL statements.
* **Formatter** converts rows into text.
* **Writer** persists formatted output.
* **Exporter** coordinates the entire export process.

---

# Streaming Architecture

Instead of executing a query and loading every record into memory:

```text
     SELECT
        │
        ▼
 Millions of Rows
        │
        ▼
Large Memory Usage
```

`pg-exporter` streams one row at a time.

```text
PostgreSQL
    │
    ▼
 One Row
    │
    ▼
Formatter
    │
    ▼
  Writer
    │
    ▼
 Next Row
```

This architecture keeps memory usage nearly constant regardless of dataset size.

---

# Flexible Query Generation

SQL generation is separated from the exporter.

```text
 Application
      │
      ▼
 QueryBuilder
      │
      ▼
SQL Statement
      │
      ▼
   Exporter
```

Applications can build SQL dynamically without changing export logic.

---

# Field Mapping

Database column names do not always match application models.

`pg-exporter` supports attribute-based mapping between database fields and exported objects.

```text
Database Column
 customer_name
       │
       ▼
Application Model
  customerName
```

This keeps SQL independent from application naming conventions.

---

# Formatter Abstraction

The exporter does not know anything about CSV, fixed-length files, or other output formats.

It simply calls:

```text
     Row
      │
      ▼
  Formatter
      │
      ▼
Formatted Text
```

Any formatter implementing the interface can be used.

Typical examples include:

* CSV
* Fixed-length records
* JSON Lines
* Custom enterprise formats

This makes formatting completely reusable.

---

# Writer Abstraction

Writing output is separated from formatting.

```text
Formatted Text
      │
      ▼
    Write
      │
      ▼
     Disk
```

The writer may write to:

* Files
* Memory
* Network streams
* Cloud storage
* Any custom destination

---

# Progress Logging

Long-running exports can report progress at configurable intervals.

```text
  10,000 Rows
      │
      ▼
 Progress Log
      │
      ▼
Continue Export
```

This provides visibility during large batch jobs while avoiding excessive logging.

---

# Two Programming Styles

## Functional API

Applications may provide simple callback functions.

```text
build()

format()

write()
```

This approach minimizes boilerplate and works well for lightweight applications.

---

## Object-Oriented API

Applications may also implement dedicated components.

```text
QueryBuilder

Formatter

Writer
```

This style integrates naturally with dependency injection and enterprise architectures.

Both approaches share the same export pipeline.

---

# Typical Use Cases

* Scheduled database exports
* CSV generation
* Fixed-length file generation
* Regulatory reporting
* Banking integrations
* ETL pipelines
* Data warehouse exports
* Batch processing
* Data migration
* Enterprise reporting

---

# Design Principles

`pg-exporter` is built around a few core principles:

* Streaming over buffering
* Composition over inheritance
* Small, focused interfaces
* Separation of responsibilities
* Pluggable components
* Constant memory usage
* Enterprise-ready architecture

---

# Integration with export-kit

`pg-exporter` focuses on retrieving data from PostgreSQL.

Formatting is delegated to **export-kit**, allowing the same formatter implementations to be reused across different export workflows.

```text
PostgreSQL
     │
     ▼
pg-exporter
     │
     ▼
 export-kit
     │
     ▼
CSV / Fixed-Length File
```

This separation keeps database access independent from output formatting.

---

# When to Use pg-exporter

Choose `pg-exporter` when you need to:

* Export large PostgreSQL tables
* Generate CSV reports efficiently
* Produce fixed-length files from PostgreSQL
* Build reusable export pipelines
* Stream millions of records with low memory usage
* Separate SQL generation, formatting, and file writing

If your application requires scalable, maintainable, and reusable PostgreSQL export pipelines, `pg-exporter` provides the building blocks without imposing a heavyweight framework.

# Ecosystem Integration

Several [**core-ts**](https://github.com/core-ts) libraries can work together.

| Library                                                     | Purpose                             |
|-------------------------------------------------------------|-------------------------------------|
| [`config-plus`](https://www.npmjs.com/package/config-plus)  | Configuration management            |
| [`logger-core`](https://www.npmjs.com/package/logger-core)  | Structured logging                  |
| [`export-kit`](https://www.npmjs.com/package/export-kit)    | File I/O, CSV and fixed-length formatting |
| [`onecore`](https://www.npmjs.com/package/onecore)          | Unified Metadata          |

Each library focuses on a single responsibility.

That demonstrates the intended layering very well.

# License

MIT License.
