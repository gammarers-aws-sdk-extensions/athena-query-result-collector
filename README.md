# Athena Query Result Collector

[![npm version](https://img.shields.io/npm/v/athena-query-result-collector?style=flat-square)](https://www.npmjs.com/package/athena-query-result-collector)
[![license](https://img.shields.io/npm/l/athena-query-result-collector?style=flat-square)](https://www.npmjs.com/package/athena-query-result-collector)
[![Node.js](https://img.shields.io/node/v/athena-query-result-collector?style=flat-square)](https://www.npmjs.com/package/athena-query-result-collector)
[![build](https://img.shields.io/github/actions/workflow/status/gammarers-aws-sdk-extensions/athena-query-result-collector/build.yml?label=build&style=flat-square)](https://github.com/gammarers-aws-sdk-extensions/athena-query-result-collector/actions/workflows/build.yml)

A TypeScript library for collecting AWS Athena query results via pagination.
It supports full collection, streaming, and page-based batch processing, and it uses [athena-query-result-pager](https://www.npmjs.com/package/athena-query-result-pager) (^0.8.x) internally.

## Features

- Collect all rows with `collect()` / `collectWith()` and metadata (`totalRows`, `pageCount`, `truncated`)
- Stream rows lazily with `stream()` as an `AsyncGenerator`, then read the same metadata from the generator return value
- Process rows per page with `processBatches()` and receive the same metadata, without buffering the full result set
- Cap output with collector `maxRows` (non-negative integer, cumulative across pages; `0` fetches nothing; distinct from pager/parser `maxRows` on one `ResultSet`)
- Report progress with `onPage` during `collect()` / `collectWith()`, including `CollectionTruncation` when unread rows remain
- Forward pager settings (`maxResults`, `queryResultType`, `parseResultSetOptions`) while keeping collector-only options separate
- Cancel long-running work with `AbortSignal` (`CollectorOptions.signal`)
- Wait for `SUCCEEDED` with `GetQueryExecution` before reading pages, and throw typed errors for `FAILED`, `CANCELLED`, timeout, and an unexpected state
- Rely on the injected `AthenaClient` for transient `GetQueryExecution` and `GetQueryResults` retries (for example `maxAttempts`)
- Typed collector errors for invalid `maxRows`, invalid wait options, concurrent use, abort, query failure, query cancellation, wait timeout, and an unexpected query state
- Access the underlying pager via `getPager()` for advanced pagination or pager iterators

## How it works

1. You pass an `AthenaClient` and optional `CollectorOptions` into `AthenaQueryResultCollector`.
2. Collection APIs call `GetQueryExecution` until the query state is `SUCCEEDED`. `FAILED` and `CANCELLED` throw a collector error that includes `StateChangeReason`. They then call [athena-query-result-pager](https://www.npmjs.com/package/athena-query-result-pager) via `forExecution(queryExecutionId)`, which sends paginated Athena `GetQueryResults` requests and parses each `ResultSet` with per-execution parser state.
3. The collector applies `maxRows`, `onPage`, and `signal` across pages. `maxRows`, when set, must be a non-negative integer. `0` stops before any page fetch. `collect()`, `stream()`, and `processBatches()` report `totalRows`, `pageCount`, and `truncated`. `stream()` returns that metadata from the generator after the rows. Transient API retries stay on the client; this package does not add another retry loop.

## Installation

### npm

```bash
npm install athena-query-result-collector @aws-sdk/client-athena
```

### yarn

```bash
yarn add athena-query-result-collector @aws-sdk/client-athena
```

### pnpm

```bash
pnpm add athena-query-result-collector @aws-sdk/client-athena
```

## Usage

### Basic collection

`collect()` loads the full result into memory. For large Athena results, prefer `stream()`, `processBatches()`, or pager iterators (see [Choosing an API](#choosing-an-api-memory)).

```typescript
import { AthenaClient } from '@aws-sdk/client-athena';
import { AthenaQueryResultCollector } from 'athena-query-result-collector';

// Region comes from the environment / shared config. Configure SDK retries on the client.
const client = new AthenaClient({
  maxAttempts: 3,
});
const collector = new AthenaQueryResultCollector(client);

const result = await collector.collect('query-execution-id');
console.log(result.rows);       // ParsedRow[]
console.log(result.totalRows);
console.log(result.pageCount);
console.log(result.truncated);  // true when rows remain past maxRows
```

### Progress (`onPage`)

`onPage` runs after every page kept by `collect()` / `collectWith()`, including the page that reaches `maxRows`. `page.rows` are the rows kept under the cap. `truncation` is `CollectionTruncation.Truncated` when unread rows remain, and `CollectionTruncation.NotTruncated` when the page does not leave unread rows.

```typescript
import {
  AthenaQueryResultCollector,
  CollectionTruncation,
} from 'athena-query-result-collector';

const collector = new AthenaQueryResultCollector(client, {
  maxRows: 1000,
  onPage: (page, totalCollected, truncation) => {
    console.log(page.rows.length, totalCollected, truncation);
    if (truncation === CollectionTruncation.Truncated) {
      console.log('unread rows remain');
    }
  },
});

await collector.collect('query-execution-id');
```

### Collection with a custom parser

`collectWith()` also builds a full in-memory `rows` array. Prefer streaming or batch processing for large results.

```typescript
const result = await collector.collectWith(
  'query-execution-id',
  (row) => ({ id: row['id'], name: row['name'] }),
);
```

### Streaming

```typescript
for await (const row of collector.stream('query-execution-id', (row) => row)) {
  console.log(row);
}
```

`for await` does not surface the generator return value. Read `CollectionCompletion` from `next()` when `done` is true. A caller `return()` does not receive that completion.

```typescript
const generator = collector.stream('query-execution-id', (row) => row);
let step = await generator.next();
while (!step.done) {
  console.log(step.value);
  step = await generator.next();
}
console.log(step.value.totalRows, step.value.pageCount, step.value.truncated);
```

### Batch processing

```typescript
const result = await collector.processBatches(
  'query-execution-id',
  (row) => row,
  async (rows, pageIndex) => {
    console.log(`processing page ${pageIndex}, rows=${rows.length}`);
    await saveToDb(rows);
  },
);
console.log(result.totalRows, result.pageCount, result.truncated);
```

### Choosing an API (memory)

| API | Memory behavior | Use when |
| --- | --- | --- |
| `collect()` / `collectWith()` | Accumulates **all** rows into one array; large results can **OOM** | Small-to-moderate results that must fit in memory, including when you need the rows and `CollectionCompletion` together |
| `stream()` | Yields one row at a time; only the current page is retained. The generator return value is `CollectionCompletion` (`totalRows`, `pageCount`, `truncated`) | Large result sets consumed row-by-row |
| `processBatches()` | Passes one page at a time; does not accumulate all rows. Returns `CollectionCompletion` | Large result sets written or forwarded in page-sized chunks |
| `getPager().forExecution(id).iterateRows()` / `iteratePages()` / `iteratePagesWith()` | Same paging model as the pager; collector options are **not** applied | Lower-level control without collector `maxRows` / `onPage` / `signal` |

### Concurrency

One `AthenaQueryResultCollector` is for **serial** use. Overlapping `collect()` / `collectWith()`, `stream()`, or `processBatches()` on the same instance throws `AthenaQueryResultCollectorConcurrentUseError`. For parallel queries, create one collector per execution (sharing the same `AthenaClient` is fine).

```typescript
const collectorA = new AthenaQueryResultCollector(client);
const collectorB = new AthenaQueryResultCollector(client);

await Promise.all([
  collectorA.collect('execution-a'),
  collectorB.collect('execution-b'),
]);
```

If you use `getPager()` directly, do not overlap pager iteration with collector methods on the same instance.

### Pager iterators via `getPager()`

`getPager()` returns an `AthenaQueryResultPager` factory. Call `forExecution(queryExecutionId)` to get an `AthenaQueryExecutionPager`, then iterate. Collector options such as `maxRows`, `onPage`, and `signal` are **not** applied when you drive the pager yourself.

```typescript
const execution = collector.getPager().forExecution('query-execution-id');

for await (const row of execution.iterateRows()) {
  console.log(row);
}

for await (const page of execution.iteratePages()) {
  console.log(page.rowCount, page.rows);
}
```

### Parser options (`parseResultSetOptions`)

Pager parser settings on `CollectorOptions` are forwarded to every page fetch:

```typescript
const collector = new AthenaQueryResultCollector(client, {
  maxResults: 500,
  parseResultSetOptions: {
    skipHeaderRow: 'auto',
    columnCountMismatchBehavior: 'warn',
  },
});

await collector.collect('query-execution-id');

const execution = collector.getPager().forExecution('query-execution-id');
await execution.fetchPage();
const decision = execution.getLastHeaderRowDecision();
console.log(decision);
```

Collector-only options (`maxRows`, `onPage`, `signal`) are **not** passed to the internal pager.
Collector `maxRows` is a cumulative cap across pages; pager/parser `maxRows` (via `parseResultSetOptions`) applies only to one `ResultSet` (one page).

### Retries and throttling

This library does not add its own retry loop around `GetQueryExecution` or page fetches. Configure retries on the `AthenaClient`:

```typescript
import { AthenaClient } from '@aws-sdk/client-athena';

const client = new AthenaClient({
  maxAttempts: 3, // total attempts per SDK call (SDK default is 3)
});
```

Omit `region` so the SDK resolves it from the environment (`AWS_REGION` / `AWS_DEFAULT_REGION`), shared config, or the runtime. Omit `retryMode` as well; the SDK default is `'standard'` (set `'adaptive'` only under sustained throttling).

### Cancellation (`AbortSignal`)

```typescript
import {
  AthenaQueryResultCollector,
  AthenaQueryResultCollectorAbortError,
} from 'athena-query-result-collector';

const controller = new AbortController();

const collector = new AthenaQueryResultCollector(client, {
  signal: controller.signal,
});

setTimeout(() => controller.abort(), 5_000);

try {
  await collector.collect('query-execution-id');
} catch (error) {
  if (error instanceof AthenaQueryResultCollectorAbortError || (error instanceof Error && error.name === 'AbortError')) {
    console.log('collection cancelled');
  } else {
    throw error;
  }
}
```

When aborted, the collector stops the query-state wait and pagination loops, and rejects waits for in-flight `GetQueryExecution` and page fetches.
In-flight HTTP requests are not cancelled unless the pager or AWS SDK client honors the same signal.
Cancellation also applies to `stream()` and `processBatches()`.

### Error handling

| Class | `code` | `name` | When |
| --- | --- | --- | --- |
| `AthenaQueryResultCollectorInvalidMaxRowsError` | `INVALID_MAX_ROWS` | `AthenaQueryResultCollectorInvalidMaxRowsError` | `maxRows` is set and is not a non-negative integer |
| `AthenaQueryResultCollectorInvalidWaitError` | `INVALID_WAIT` | `AthenaQueryResultCollectorInvalidWaitError` | `waitTimeoutMs` is not an integer greater than or equal to 0, or `waitIntervalMs` is not an integer greater than or equal to 1 |
| `AthenaQueryResultCollectorQueryFailedError` | `QUERY_FAILED` | `AthenaQueryResultCollectorQueryFailedError` | `GetQueryExecution` reports `FAILED`. `stateChangeReason` is Athena's `StateChangeReason` |
| `AthenaQueryResultCollectorQueryCancelledError` | `QUERY_CANCELLED` | `AthenaQueryResultCollectorQueryCancelledError` | `GetQueryExecution` reports `CANCELLED`. `stateChangeReason` is Athena's `StateChangeReason` |
| `AthenaQueryResultCollectorQueryWaitTimeoutError` | `QUERY_WAIT_TIMEOUT` | `AthenaQueryResultCollectorQueryWaitTimeoutError` | The query is still `QUEUED` or `RUNNING` when the wait timeout elapses |
| `AthenaQueryResultCollectorUnexpectedQueryStateError` | `UNEXPECTED_QUERY_STATE` | `AthenaQueryResultCollectorUnexpectedQueryStateError` | The query state is missing or is not `SUCCEEDED`, `FAILED`, `CANCELLED`, `QUEUED`, or `RUNNING` |
| `AthenaQueryResultCollectorConcurrentUseError` | `CONCURRENT_USE` | `AthenaQueryResultCollectorConcurrentUseError` | A second `collect` / `stream` / `processBatches` starts on a busy instance |
| `AthenaQueryResultCollectorAbortError` | `ABORT` | `AbortError` | `CollectorOptions.signal` aborts, or an upstream abort (`name === 'AbortError'`) is normalized |

Pager, parser, and AWS SDK `Error` instances are rethrown unchanged. Non-`Error` rejections are wrapped in `Error` with `cause` when available.

```typescript
import {
  AthenaQueryResultCollectorAbortError,
  AthenaQueryResultCollectorConcurrentUseError,
  AthenaQueryResultPagerInvalidMaxResultsError,
} from 'athena-query-result-collector';

try {
  await collector.collect('query-execution-id');
} catch (error) {
  if (error instanceof AthenaQueryResultPagerInvalidMaxResultsError) {
    throw error;
  }

  if (error instanceof AthenaQueryResultCollectorAbortError || (error instanceof Error && error.name === 'AbortError')) {
    return;
  }

  if (error instanceof AthenaQueryResultCollectorConcurrentUseError) {
    throw error;
  }

  throw error;
}
```

## Options

`CollectorOptions` extends `PagerOptions` from `athena-query-result-pager` 0.8.x.
Only pager fields are forwarded to the internal `AthenaQueryResultPager` instance.

### Collector options

| Option | Type | Description |
| --- | --- | --- |
| `maxRows` | `number` | Cumulative row limit **across all pages** for `collect()` / `collectWith()` / `stream()` / `processBatches()`. Non-negative integer. Omitted means unlimited. `0` fetches no pages: every API returns `CollectionCompletion` with `totalRows` `0`, `pageCount` `0`, and `truncated: true`. `collect()` / `collectWith()` also return no rows. `stream()` yields nothing. `processBatches()` does not call the batch processor. Distinct from pager/parser `maxRows`, which caps rows inside a single Athena `ResultSet` (one page) |
| `onPage` | `(page: PageResult<T>, totalCollected: number, truncation: CollectionTruncation) => void \| Promise<void>` | Called after each fetched page in `collect()` / `collectWith()`, including the page that reaches `maxRows`. `page.rows` are the rows kept under the cap. `truncation` is `CollectionTruncation.Truncated` when unread rows remain, and `CollectionTruncation.NotTruncated` otherwise |
| `signal` | `AbortSignal` | Cancel the query-state wait, collection/streaming/batch loops, and pending `GetQueryExecution` or page-fetch waits (throws `AthenaQueryResultCollectorAbortError` with `name === 'AbortError'`) |

### Per-call wait options

`collect()`, `collectWith()`, `stream()`, and `processBatches()` take an optional `QueryWaitOptions` argument after their existing parameters. The collector calls `GetQueryExecution` until the state is `SUCCEEDED`, then reads pages. `maxRows: 0` still waits, and a failed or cancelled query throws instead of returning an empty result.

| Option | Type | Description |
| --- | --- | --- |
| `waitTimeoutMs` | `number` | Maximum wait for `SUCCEEDED`, in milliseconds. Integer greater than or equal to 0. Omitted means 600000. `0` checks once and times out when the query is still `QUEUED` or `RUNNING` |
| `waitIntervalMs` | `number` | Time between `GetQueryExecution` calls, in milliseconds. Integer greater than or equal to 1. Omitted means 1000. When less time remains than this interval, the collector waits only for the time that remains |

```typescript
await collector.collect('query-execution-id', {
  waitTimeoutMs: 30_000,
  waitIntervalMs: 500,
});
```

### Pager options (forwarded)

| Option | Type | Description |
| --- | --- | --- |
| `maxResults` | `number` | `MaxResults` per `GetQueryResults` request, integer `1`–`1000` (default: `1000`) |
| `queryResultType` | `QueryResultType` | Result type forwarded to Athena (default: `DATA_ROWS`) |
| `parseResultSetOptions` | `ParseResultSetOptions` | Parser options applied on every page |

### Re-exported types and values

The package re-exports `ParsedRow`, `RowParser`, `PageResult`, `PagerOptions`, `ParseResultSetOptions`, `HeaderRowDecision`, and `QueryResultType`, plus `AthenaQueryResultPager`, `AthenaQueryExecutionPager`, `CollectionTruncation`, `CollectionCompletion`, `CollectResult`, `QueryWaitOptions`, collector errors `AthenaQueryResultCollectorError`, `AthenaQueryResultCollectorConcurrentUseError`, `AthenaQueryResultCollectorAbortError`, `AthenaQueryResultCollectorInvalidMaxRowsError`, `AthenaQueryResultCollectorInvalidWaitError`, `AthenaQueryResultCollectorQueryFailedError`, `AthenaQueryResultCollectorQueryCancelledError`, `AthenaQueryResultCollectorQueryWaitTimeoutError`, and `AthenaQueryResultCollectorUnexpectedQueryStateError`, and pager errors `AthenaQueryResultPagerError`, `AthenaQueryResultPagerInvalidMaxResultsError`, `AthenaQueryResultPagerEmptyQueryExecutionIdError`, and `AthenaQueryResultPagerConcurrentAccessError`.

## Requirements

- Node.js >= 20.0.0
- AWS Athena access configured for your runtime (credentials and region via the environment or shared config)
- Runtime dependency: `@aws-sdk/client-athena` (pass an `AthenaClient` to the collector)
- Bundled dependency: `athena-query-result-pager` ^0.8.x

## License

This project is licensed under the Apache-2.0 License.
