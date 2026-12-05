import { AthenaClient, GetQueryExecutionCommand } from '@aws-sdk/client-athena';
import {
  AthenaQueryResultPager,
  type AthenaQueryExecutionPager,
  type ParsedRow,
  type RowParser,
  type PageResult,
  type PagerOptions,
} from 'athena-query-result-pager';
import {
  AthenaQueryResultCollectorError,
  AthenaQueryResultCollectorAbortError,
  AthenaQueryResultCollectorConcurrentUseError,
  AthenaQueryResultCollectorInvalidMaxRowsError,
  AthenaQueryResultCollectorInvalidWaitError,
  AthenaQueryResultCollectorQueryCancelledError,
  AthenaQueryResultCollectorQueryFailedError,
  AthenaQueryResultCollectorQueryWaitTimeoutError,
  AthenaQueryResultCollectorUnexpectedQueryStateError,
} from './core/errors';
import {
  isCollectionTruncated,
  isMaxRowsReached,
  isValidMaxRows,
  pageFillsRowBudget,
  remainingRowBudget,
} from './core/max-rows-predicates';
import { hasMorePages } from './core/page-predicates';
import {
  isQueryCancelled,
  isQueryFailed,
  isQueryInProgress,
  isQuerySucceeded,
  isValidWaitIntervalMs,
  isValidWaitTimeoutMs,
  isWaitTimedOut,
  remainingWaitMs,
} from './core/query-execution-predicates';

const DEFAULT_QUERY_WAIT_TIMEOUT_MS = 600_000;
const DEFAULT_QUERY_WAIT_INTERVAL_MS = 1_000;

/**
 * Whether a page handled by `collect` / `collectWith` left unread rows.
 *
 * `NotTruncated` covers pages under `maxRows`, and a last page that ends exactly on the cap.
 */
export enum CollectionTruncation {
  /** No unread rows were left by this page. */
  NotTruncated = 'not-truncated',
  /** Rows were dropped from this page, or a continuation token remains. */
  Truncated = 'truncated',
}

/**
 * Options for {@link AthenaQueryResultCollector}.
 *
 * Extends {@link PagerOptions} from `athena-query-result-pager` (for example `maxResults`,
 * `queryResultType`, and `parseResultSetOptions`), plus collection-specific limits,
 * progress callbacks, and cancellation.
 *
 * Transient API failures (throttling, 5xx, network errors) are retried by the injected
 * {@link AthenaClient} (for example `maxAttempts`). This collector does not add an
 * application-level retry loop on top of `GetQueryExecution` or `GetQueryResults`.
 */
export interface CollectorOptions extends PagerOptions {
  /**
   * Maximum number of rows to collect or process across **all pages**.
   *
   * This is a collector-level cumulative cap for {@link AthenaQueryResultCollector.collect},
   * {@link AthenaQueryResultCollector.collectWith}, {@link AthenaQueryResultCollector.stream},
   * and {@link AthenaQueryResultCollector.processBatches}.
   * It is **not** the pager/parser `maxRows` option, which limits rows inside a single Athena
   * `ResultSet` (one page).
   *
   * Must be a non-negative integer when set. `0` fetches no pages.
   * {@link AthenaQueryResultCollector.collect} and {@link AthenaQueryResultCollector.collectWith}
   * then return no rows, `pageCount` `0`, and `truncated: true`.
   * {@link AthenaQueryResultCollector.stream} finishes without yielding and returns
   * {@link CollectionCompletion} with `truncated: true` and `pageCount` `0`.
   * {@link AthenaQueryResultCollector.processBatches} does not call the batch processor and returns the same completion.
   *
   * @defaultValue Unlimited when omitted.
   */
  maxRows?: number;
  /**
   * Callback invoked after each page is fetched in {@link AthenaQueryResultCollector.collect}
   * and {@link AthenaQueryResultCollector.collectWith}.
   *
   * Also runs for the page that reaches `maxRows`. On that page, `page.rows` contains only
   * the rows kept under the cap, and `page.rowCount` matches that kept length. The fetched
   * page object is not mutated.
   *
   * @param page - Page just retrieved. `rows` are the rows kept under `maxRows`.
   * @param totalCollected - Cumulative row count after appending this page (respecting `maxRows`).
   * @param truncation - {@link CollectionTruncation.Truncated} when this page stopped collection
   *   with unread rows still remaining. {@link CollectionTruncation.NotTruncated} on earlier pages
   *   and when the result set ends exactly at `maxRows`.
   */
  onPage?: <T>(
    page: PageResult<T>,
    totalCollected: number,
    truncation: CollectionTruncation,
  ) => void | Promise<void>;
  /**
   * Optional `AbortSignal` to cancel long-running collection, streaming, or batch processing.
   *
   * When aborted, the collector stops the query-state wait and pagination loops, and rejects
   * waits for in-flight `GetQueryExecution` and page fetches,
   * then throws {@link AthenaQueryResultCollectorAbortError}
   * (`name === 'AbortError'` for AbortSignal ecosystem compatibility).
   * In-flight HTTP requests are not cancelled unless the underlying pager or AWS SDK client
   * honors the same signal.
   */
  signal?: AbortSignal;
}

/**
 * Row-count metadata returned when a collector operation stops.
 *
 * Shared by {@link AthenaQueryResultCollector.collect}, {@link AthenaQueryResultCollector.collectWith},
 * {@link AthenaQueryResultCollector.stream}, and {@link AthenaQueryResultCollector.processBatches}.
 * `stream` yields rows first and returns this value from the generator.
 * `for await` does not surface that return value.
 */
export interface CollectionCompletion {
  /**
   * Rows kept under `maxRows`.
   * For {@link CollectResult}, this is `rows.length`.
   */
  totalRows: number;
  /**
   * Number of pages fetched from Athena before stopping.
   * `0` when `maxRows` is `0`.
   */
  pageCount: number;
  /**
   * `true` when `maxRows` stopped the operation while unread rows remained:
   * rows were dropped from the last page, or that page still had a continuation token.
   * Also `true` when `maxRows` is `0`, because the cap stopped the operation before any page was fetched.
   * `false` when the result set ended exactly at the cap, or when the cap was not reached.
   */
  truncated: boolean;
}

/**
 * Result of {@link AthenaQueryResultCollector.collect} or {@link AthenaQueryResultCollector.collectWith}.
 *
 * `rows` holds the full collected set in memory. For large result sets prefer
 * {@link AthenaQueryResultCollector.stream}, {@link AthenaQueryResultCollector.processBatches},
 * or the pager iterators from {@link AthenaQueryResultCollector.getPager}.
 *
 * @typeParam T - Row type produced by the collector or custom {@link RowParser}.
 */
export interface CollectResult<T> extends CollectionCompletion {
  /**
   * All collected rows (possibly truncated when `maxRows` is set).
   * This array retains every collected row in memory.
   */
  rows: T[];
}

/**
 * Per-call settings for waiting until a query execution reaches `SUCCEEDED`.
 *
 * Passed to {@link AthenaQueryResultCollector.collect}, {@link AthenaQueryResultCollector.collectWith},
 * {@link AthenaQueryResultCollector.stream}, and {@link AthenaQueryResultCollector.processBatches}.
 */
export interface QueryWaitOptions {
  /**
   * Maximum time to wait for `SUCCEEDED`, in milliseconds.
   *
   * `0` checks `GetQueryExecution` once and times out when the query is still `QUEUED` or `RUNNING`.
   *
   * @defaultValue 600000
   */
  waitTimeoutMs?: number;
  /**
   * Time between `GetQueryExecution` calls, in milliseconds.
   *
   * When less time remains than this interval, the collector waits only for the time that remains.
   *
   * @defaultValue 1000
   */
  waitIntervalMs?: number;
}

/**
 * Collects AWS Athena query results by paginating `GetQueryResults` through
 * {@link AthenaQueryResultPager}.
 *
 * Supports full in-memory collection, lazy row streaming, and per-page batch processing,
 * with optional row limits and cancellation via {@link AbortSignal}.
 *
 * Collection starts by waiting until `GetQueryExecution` reports `SUCCEEDED`.
 * Transient `GetQueryExecution` and `GetQueryResults` failures are retried by the injected
 * {@link AthenaClient} (for example `maxAttempts`). This class does not add another retry loop.
 *
 * {@link AthenaQueryResultCollector.stream} and {@link AthenaQueryResultCollector.processBatches}
 * paginate like the pager page iterators by fetching pages through
 * collector abort checks and error normalization. Both return {@link CollectionCompletion}.
 *
 * Memory guidance: {@link AthenaQueryResultCollector.collect} and
 * {@link AthenaQueryResultCollector.collectWith} accumulate every row into an array and may
 * exhaust process memory on large results. Prefer {@link AthenaQueryResultCollector.stream}
 * or {@link AthenaQueryResultCollector.processBatches} for large sets, or use
 * {@link AthenaQueryResultCollector.getPager} and call `iterateRows` / `iteratePages`
 * (or `iteratePagesWith`) for lower-level streaming.
 *
 * Concurrency: One instance is **not** safe for overlapping {@link AthenaQueryResultCollector.collect},
 * {@link AthenaQueryResultCollector.collectWith}, {@link AthenaQueryResultCollector.stream}, or
 * {@link AthenaQueryResultCollector.processBatches} calls. Each operation obtains an
 * {@link AthenaQueryExecutionPager} via {@link AthenaQueryResultPager.forExecution} so parser state
 * stays isolated per query. A second in-flight operation throws. For parallel work, create separate
 * collector instances (sharing the same `AthenaClient` is fine). Direct pager use via
 * {@link AthenaQueryResultCollector.getPager} must also be serialized with collector operations.
 */
export class AthenaQueryResultCollector {

  private readonly client: AthenaClient;
  private readonly pager: AthenaQueryResultPager;
  private readonly options: CollectorOptions;
  private readonly signal?: AbortSignal;
  private activeOperation?: 'collect' | 'stream' | 'processBatches';

  /**
   * Creates a collector bound to `client` and optional {@link CollectorOptions}.
   *
   * @param client - AWS SDK v3 `AthenaClient` used to fetch query results.
   * @param options - Collection limits, pager settings, and optional abort signal.
   * @throws {AthenaQueryResultCollectorInvalidMaxRowsError} When `maxRows` is set and is not a non-negative integer.
   * @throws {AthenaQueryResultPagerInvalidMaxResultsError} When `maxResults` is not an integer in `1..1000`.
   */
  constructor(client: AthenaClient, options: CollectorOptions = {}) {
    const maxRows = options.maxRows;
    if (maxRows !== undefined && !isValidMaxRows(maxRows)) {
      throw new AthenaQueryResultCollectorInvalidMaxRowsError(maxRows);
    }

    this.client = client;
    this.pager = new AthenaQueryResultPager(client, this.toPagerOptions(options));
    this.options = options;
    this.signal = options.signal;
  }

  /**
   * Picks pager-only fields from {@link CollectorOptions} for {@link AthenaQueryResultPager}.
   *
   * Collector-specific options (`maxRows`, `onPage`, `signal`) are not forwarded.
   *
   * @param options - Full collector options from the constructor.
   * @returns Pager options with collector-only fields omitted.
   */
  private toPagerOptions(options: CollectorOptions): PagerOptions {
    const pagerOptions: PagerOptions = {};

    if (options.maxResults !== undefined) {
      pagerOptions.maxResults = options.maxResults;
    }
    if (options.queryResultType !== undefined) {
      pagerOptions.queryResultType = options.queryResultType;
    }
    if (options.parseResultSetOptions !== undefined) {
      pagerOptions.parseResultSetOptions = options.parseResultSetOptions;
    }

    return pagerOptions;
  }

  /**
   * Marks the start of a collector operation and rejects overlapping use of the same instance.
   *
   * @param operation - The operation being started.
   * @throws {AthenaQueryResultCollectorConcurrentUseError} When another operation is already in flight on this collector.
   */
  private beginOperation(operation: 'collect' | 'stream' | 'processBatches'): void {
    if (this.activeOperation !== undefined) {
      throw new AthenaQueryResultCollectorConcurrentUseError(this.activeOperation);
    }

    this.activeOperation = operation;
  }

  /**
   * Clears the in-flight operation marker after `collect`, `stream`, or `processBatches` completes.
   */
  private endOperation(): void {
    this.activeOperation = undefined;
  }

  /**
   * Yields result pages until Athena returns no continuation token.
   *
   * Same pagination shape as {@link AthenaQueryExecutionPager.iteratePagesWith}: fetch a page,
   * yield it, then continue while {@link hasMorePages} is true. Each fetch goes through
   * {@link AthenaQueryResultCollector.fetchPage} so abort and error normalization stay on
   * the collector. Transient API retries are left to {@link AthenaClient}.
   *
   * @typeParam T - Output type produced by `rowParser`.
   * @param execution - Execution-scoped pager handle from {@link AthenaQueryResultPager.forExecution}.
   * @param rowParser - Converts each parsed row into `T`.
   * @yields Successive pages in execution order.
   */
  private async *iteratePages<T>(
    execution: AthenaQueryExecutionPager,
    rowParser: RowParser<T>,
  ): AsyncGenerator<PageResult<T>> {
    let nextToken: string | undefined;

    do {
      const page = await this.fetchPage(execution, rowParser, nextToken);
      yield page;
      nextToken = page.nextToken;
    } while (hasMorePages(nextToken));
  }

  /**
   * Collects all rows as dictionary-shaped {@link ParsedRow} objects into a single in-memory array.
   *
   * Suitable for small-to-moderate results. Large result sets can exhaust process memory (OOM);
   * use {@link AthenaQueryResultCollector.stream}, {@link AthenaQueryResultCollector.processBatches},
   * or pager iterators via {@link AthenaQueryResultCollector.getPager} instead.
   *
   * When {@link CollectorOptions.maxRows} is `0`, no pages are fetched. The result has no rows,
   * `pageCount` `0`, and `truncated` `true`. The query is still waited on first.
   *
   * @param queryExecutionId - Athena query execution identifier.
   * @param waitOptions - Per-call limit and interval for the `GetQueryExecution` wait.
   * @returns Aggregated rows and collection metadata.
   * @throws {AthenaQueryResultCollectorInvalidWaitError} When a wait option is not a usable integer.
   * @throws {AthenaQueryResultCollectorQueryFailedError} When the query state is `FAILED`.
   * @throws {AthenaQueryResultCollectorQueryCancelledError} When the query state is `CANCELLED`.
   * @throws {AthenaQueryResultCollectorQueryWaitTimeoutError} When the query is still in progress after the wait.
   * @throws {AthenaQueryResultCollectorUnexpectedQueryStateError} When the query state is missing or unrecognized.
   * @throws {AthenaQueryResultCollectorAbortError} When `AbortSignal` aborts (`name === 'AbortError'`).
   * @throws {AthenaQueryResultCollectorConcurrentUseError} When another operation is already in flight.
   * @throws {Error} When `GetQueryExecution` or a page fetch fails. Intentional `Error` subclasses from the
   *   pager or parser (for example {@link AthenaQueryResultPagerError}) are rethrown unchanged.
   */
  async collect(
    queryExecutionId: string,
    waitOptions?: QueryWaitOptions,
  ): Promise<CollectResult<ParsedRow>> {
    return this.collectWith(queryExecutionId, (row) => row, waitOptions);
  }

  /**
   * Collects all rows and maps each {@link ParsedRow} through `rowParser` into a single in-memory array.
   *
   * Paginates like {@link AthenaQueryExecutionPager.iteratePagesWith} via
   * {@link AthenaQueryResultCollector.iteratePages}, applying collector options
   * (`maxRows`, `onPage`, `signal`) on each fetched page.
   *
   * Accumulates every transformed row before returning. Suitable for small-to-moderate results.
   * Large result sets can exhaust process memory (OOM); prefer
   * {@link AthenaQueryResultCollector.stream} or {@link AthenaQueryResultCollector.processBatches},
   * or call `forExecution(queryExecutionId)` on {@link AthenaQueryResultCollector.getPager}
   * and use `iterateRows` / `iteratePages` / `iteratePagesWith` on that handle.
   *
   * Respects {@link CollectorOptions.maxRows}, invokes {@link CollectorOptions.onPage} after each page
   * (including the page that reaches the cap, with only the kept rows),
   * and honors {@link CollectorOptions.signal} between pages.
   * When `maxRows` is `0`, no pages are fetched and the result is `truncated` with `pageCount` `0`.
   * The query is still waited on first, so a failed or cancelled execution throws instead of
   * returning that empty result.
   *
   * @typeParam T - Output type produced by `rowParser`.
   * @param queryExecutionId - Athena query execution identifier.
   * @param rowParser - Converts each parsed row into `T`.
   * @param waitOptions - Per-call limit and interval for the `GetQueryExecution` wait.
   * @returns Aggregated transformed rows and collection metadata.
   * @throws {AthenaQueryResultCollectorInvalidWaitError} When a wait option is not a usable integer.
   * @throws {AthenaQueryResultCollectorQueryFailedError} When the query state is `FAILED`.
   * @throws {AthenaQueryResultCollectorQueryCancelledError} When the query state is `CANCELLED`.
   * @throws {AthenaQueryResultCollectorQueryWaitTimeoutError} When the query is still in progress after the wait.
   * @throws {AthenaQueryResultCollectorUnexpectedQueryStateError} When the query state is missing or unrecognized.
   * @throws {AthenaQueryResultCollectorAbortError} When `AbortSignal` aborts (`name === 'AbortError'`).
   * @throws {AthenaQueryResultCollectorConcurrentUseError} When another operation is already in flight.
   * @throws {Error} When `GetQueryExecution` or a page fetch fails. Intentional `Error` subclasses from the
   *   pager or parser (for example {@link AthenaQueryResultPagerError}) are rethrown unchanged.
   */
  async collectWith<T>(
    queryExecutionId: string,
    rowParser: RowParser<T>,
    waitOptions?: QueryWaitOptions,
  ): Promise<CollectResult<T>> {
    this.beginOperation('collect');

    const rows: T[] = [];
    let pageCount = 0;
    let truncated = false;

    try {
      await this.waitForSucceededQuery(queryExecutionId, waitOptions);

      if (isMaxRowsReached(0, this.options.maxRows)) {
        return {
          rows,
          totalRows: 0,
          pageCount,
          truncated: true,
        };
      }

      const execution = this.pager.forExecution(queryExecutionId);

      this.ensureNotAborted();

      for await (const page of this.iteratePages(execution, rowParser)) {
        this.ensureNotAborted();

        pageCount++;

        const remaining = remainingRowBudget(rows.length, this.options.maxRows);
        if (pageFillsRowBudget(page.rows.length, remaining)) {
          const keptRows = page.rows.slice(0, remaining);
          rows.push(...keptRows);
          // Unread rows remain only when this page dropped rows or Athena has another page.
          let truncation = CollectionTruncation.NotTruncated;
          if (isCollectionTruncated(page.rows.length, remaining, page.nextToken)) {
            truncated = true;
            truncation = CollectionTruncation.Truncated;
          }

          if (this.options.onPage) {
            this.ensureNotAborted();
            await this.options.onPage(
              { ...page, rows: keptRows, rowCount: keptRows.length },
              rows.length,
              truncation,
            );
          }
          break;
        }

        rows.push(...page.rows);

        if (this.options.onPage) {
          this.ensureNotAborted();
          await this.options.onPage(page, rows.length, CollectionTruncation.NotTruncated);
        }
      }

      return {
        rows,
        totalRows: rows.length,
        pageCount,
        truncated,
      };
    } finally {
      this.endOperation();
    }
  }

  /**
   * Lazily yields rows one at a time without buffering the full result set in memory.
   *
   * Paginates like {@link AthenaQueryExecutionPager.iteratePagesWith} via
   * {@link AthenaQueryResultCollector.iteratePages}, so the generator can tell a cap stop
   * from the end of the result set. Adds {@link CollectorOptions.maxRows} and
   * {@link CollectorOptions.signal} handling.
   *
   * Prefer this over {@link AthenaQueryResultCollector.collect} /
   * {@link AthenaQueryResultCollector.collectWith} when the result set may be large.
   * Only the current page is retained while iterating.
   *
   * Stops after {@link CollectorOptions.maxRows} rows when set. When `maxRows` is `0`,
   * the generator finishes without fetching or yielding and returns a truncated completion.
   * The query is still waited on first.
   * Checks {@link CollectorOptions.signal} before each page fetch and before each yielded row.
   *
   * `for await` does not surface the completion. Read {@link CollectionCompletion} from
   * `next()` once `done` is `true`. A caller `return()` keeps the value it passed
   * and does not receive this completion.
   *
   * @typeParam T - Output type produced by `rowParser`.
   * @param queryExecutionId - Athena query execution identifier.
   * @param rowParser - Converts each parsed row into `T`.
   * @param waitOptions - Per-call limit and interval for the `GetQueryExecution` wait.
   * @yields Successive `T` values in execution order.
   * @returns Async generator whose own return value is {@link CollectionCompletion}.
   * The return value is `undefined` when the caller closes the generator with `return(undefined)`.
   * @throws {AthenaQueryResultCollectorInvalidWaitError} When a wait option is not a usable integer.
   * @throws {AthenaQueryResultCollectorQueryFailedError} When the query state is `FAILED`.
   * @throws {AthenaQueryResultCollectorQueryCancelledError} When the query state is `CANCELLED`.
   * @throws {AthenaQueryResultCollectorQueryWaitTimeoutError} When the query is still in progress after the wait.
   * @throws {AthenaQueryResultCollectorUnexpectedQueryStateError} When the query state is missing or unrecognized.
   * @throws {AthenaQueryResultCollectorAbortError} When `AbortSignal` aborts (`name === 'AbortError'`).
   * @throws {AthenaQueryResultCollectorConcurrentUseError} When another operation is already in flight.
   * @throws {Error} When `GetQueryExecution` or a page fetch fails. Intentional `Error` subclasses from the
   *   pager or parser (for example {@link AthenaQueryResultPagerError}) are rethrown unchanged.
   */
  async *stream<T>(
    queryExecutionId: string,
    rowParser: RowParser<T>,
    waitOptions?: QueryWaitOptions,
  ): AsyncGenerator<T, CollectionCompletion | undefined> {
    this.beginOperation('stream');

    try {
      await this.waitForSucceededQuery(queryExecutionId, waitOptions);

      if (isMaxRowsReached(0, this.options.maxRows)) {
        return { totalRows: 0, pageCount: 0, truncated: true };
      }

      const execution = this.pager.forExecution(queryExecutionId);

      this.ensureNotAborted();

      let totalRows = 0;
      let pageCount = 0;

      for await (const page of this.iteratePages(execution, rowParser)) {
        this.ensureNotAborted();
        pageCount++;

        const remaining = remainingRowBudget(totalRows, this.options.maxRows);
        const rowsToYield = remaining === undefined ? page.rows : page.rows.slice(0, remaining);

        for (const row of rowsToYield) {
          this.ensureNotAborted();
          yield row;
          totalRows++;
        }

        if (pageFillsRowBudget(page.rows.length, remaining)) {
          return {
            totalRows,
            pageCount,
            truncated: isCollectionTruncated(page.rows.length, remaining, page.nextToken),
          };
        }
      }

      return { totalRows, pageCount, truncated: false };
    } finally {
      this.endOperation();
    }
  }

  /**
   * Processes each fetched page through `batchProcessor` without accumulating all rows in memory.
   *
   * Paginates like {@link AthenaQueryExecutionPager.iteratePagesWith} via
   * {@link AthenaQueryResultCollector.iteratePages}, adding
   * {@link CollectorOptions.maxRows} and {@link CollectorOptions.signal} handling.
   *
   * Prefer this over {@link AthenaQueryResultCollector.collect} /
   * {@link AthenaQueryResultCollector.collectWith} when writing or forwarding page-sized chunks
   * from a large result set. Only the current page is passed to `batchProcessor`.
   *
   * Respects {@link CollectorOptions.maxRows} across pages and checks
   * {@link CollectorOptions.signal} before each fetch and before invoking `batchProcessor`.
   * When `maxRows` is `0`, no pages are fetched, `batchProcessor` is not called, and the
   * completion is `truncated` with `pageCount` `0`. The query is still waited on first.
   *
   * @typeParam T - Output type produced by `rowParser`.
   * @param queryExecutionId - Athena query execution identifier.
   * @param rowParser - Converts each parsed row into `T`.
   * @param batchProcessor - Receives the rows for one page and its zero-based index.
   * @param waitOptions - Per-call limit and interval for the `GetQueryExecution` wait.
   * @returns {@link CollectionCompletion} for the pages that were processed.
   * @throws {AthenaQueryResultCollectorInvalidWaitError} When a wait option is not a usable integer.
   * @throws {AthenaQueryResultCollectorQueryFailedError} When the query state is `FAILED`.
   * @throws {AthenaQueryResultCollectorQueryCancelledError} When the query state is `CANCELLED`.
   * @throws {AthenaQueryResultCollectorQueryWaitTimeoutError} When the query is still in progress after the wait.
   * @throws {AthenaQueryResultCollectorUnexpectedQueryStateError} When the query state is missing or unrecognized.
   * @throws {AthenaQueryResultCollectorAbortError} When `AbortSignal` aborts (`name === 'AbortError'`).
   * @throws {AthenaQueryResultCollectorConcurrentUseError} When another operation is already in flight.
   * @throws {Error} When `GetQueryExecution` or a page fetch fails. Intentional `Error` subclasses from the
   *   pager or parser (for example {@link AthenaQueryResultPagerError}) are rethrown unchanged.
   */
  async processBatches<T>(
    queryExecutionId: string,
    rowParser: RowParser<T>,
    batchProcessor: (rows: T[], pageIndex: number) => void | Promise<void>,
    waitOptions?: QueryWaitOptions,
  ): Promise<CollectionCompletion> {
    this.beginOperation('processBatches');

    try {
      await this.waitForSucceededQuery(queryExecutionId, waitOptions);

      if (isMaxRowsReached(0, this.options.maxRows)) {
        return { totalRows: 0, pageCount: 0, truncated: true };
      }

      const execution = this.pager.forExecution(queryExecutionId);

      this.ensureNotAborted();

      let pageCount = 0;
      let totalRows = 0;

      for await (const page of this.iteratePages(execution, rowParser)) {
        this.ensureNotAborted();

        const remaining = remainingRowBudget(totalRows, this.options.maxRows);
        const rowsToProcess = remaining === undefined ? page.rows : page.rows.slice(0, remaining);

        this.ensureNotAborted();
        await batchProcessor(rowsToProcess, pageCount);

        pageCount++;
        totalRows += rowsToProcess.length;

        if (pageFillsRowBudget(page.rows.length, remaining)) {
          return {
            totalRows,
            pageCount,
            truncated: isCollectionTruncated(page.rows.length, remaining, page.nextToken),
          };
        }
      }

      return { totalRows, pageCount, truncated: false };
    } finally {
      this.endOperation();
    }
  }

  /**
   * Waits until `GetQueryExecution` reports `SUCCEEDED`.
   *
   * `FAILED` and `CANCELLED` throw with Athena's `StateChangeReason`.
   * `QUEUED` and `RUNNING` are checked again until {@link QueryWaitOptions.waitTimeoutMs}.
   * Any other state, including a missing state, throws without further waits.
   * `GetQueryExecution` errors that are already `Error` instances are rethrown unchanged.
   *
   * @param queryExecutionId - Athena query execution identifier.
   * @param waitOptions - Per-call limit and interval. Omitted fields use the collector defaults.
   * @throws {AthenaQueryResultCollectorInvalidWaitError} When a wait option is not a usable integer.
   * @throws {AthenaQueryResultCollectorQueryFailedError} When the query state is `FAILED`.
   * @throws {AthenaQueryResultCollectorQueryCancelledError} When the query state is `CANCELLED`.
   * @throws {AthenaQueryResultCollectorQueryWaitTimeoutError} When the query is still in progress after the wait.
   * @throws {AthenaQueryResultCollectorUnexpectedQueryStateError} When the query state is missing or unrecognized.
   * @throws {AthenaQueryResultCollectorAbortError} When `AbortSignal` aborts.
   * @throws {Error} When `GetQueryExecution` fails with an existing `Error`.
   */
  private async waitForSucceededQuery(
    queryExecutionId: string,
    waitOptions: QueryWaitOptions | undefined,
  ): Promise<void> {
    if (!isValidWaitTimeoutMs(waitOptions?.waitTimeoutMs)) {
      throw new AthenaQueryResultCollectorInvalidWaitError('waitTimeoutMs');
    }
    if (!isValidWaitIntervalMs(waitOptions?.waitIntervalMs)) {
      throw new AthenaQueryResultCollectorInvalidWaitError('waitIntervalMs');
    }

    const timeoutMs = waitOptions?.waitTimeoutMs ?? DEFAULT_QUERY_WAIT_TIMEOUT_MS;
    const intervalMs = waitOptions?.waitIntervalMs ?? DEFAULT_QUERY_WAIT_INTERVAL_MS;
    const startedAt = Date.now();

    // Each pass returns on SUCCEEDED or throws on a terminal state, an unrecognized state, or timeout.
    for (;;) {
      const output = await this.getQueryExecution(queryExecutionId);
      const state = output.QueryExecution?.Status?.State;
      const stateChangeReason = output.QueryExecution?.Status?.StateChangeReason;

      if (isQuerySucceeded(state)) {
        return;
      }
      if (isQueryFailed(state)) {
        throw new AthenaQueryResultCollectorQueryFailedError(queryExecutionId, stateChangeReason);
      }
      if (isQueryCancelled(state)) {
        throw new AthenaQueryResultCollectorQueryCancelledError(queryExecutionId, stateChangeReason);
      }
      if (!isQueryInProgress(state)) {
        throw new AthenaQueryResultCollectorUnexpectedQueryStateError(queryExecutionId, state);
      }

      const now = Date.now();
      if (isWaitTimedOut(now, startedAt, timeoutMs)) {
        throw new AthenaQueryResultCollectorQueryWaitTimeoutError(queryExecutionId, state, timeoutMs);
      }

      await this.waitForInterval(Math.min(intervalMs, remainingWaitMs(now, startedAt, timeoutMs)));
    }
  }

  /**
   * Loads the current Athena query execution.
   *
   * Checks {@link CollectorOptions.signal} before the call and while it is in flight.
   *
   * @param queryExecutionId - Athena query execution identifier.
   * @returns The `GetQueryExecution` response.
   * @throws {AthenaQueryResultCollectorAbortError} When `AbortSignal` aborts.
   * @throws {Error} When the call fails. Existing `Error` instances are rethrown unchanged.
   */
  private async getQueryExecution(queryExecutionId: string) {
    this.ensureNotAborted();
    try {
      return await this.raceWithAbort(
        this.client.send(new GetQueryExecutionCommand({
          QueryExecutionId: queryExecutionId,
        })),
      );
    } catch (error: unknown) {
      this.ensureNotAborted();
      throw this.normalizeError(error);
    }
  }

  /**
   * Waits between `GetQueryExecution` calls and stops early when {@link CollectorOptions.signal} aborts.
   *
   * @param ms - Delay in milliseconds.
   * @throws {AthenaQueryResultCollectorAbortError} When `AbortSignal` aborts during the delay.
   */
  private waitForInterval(ms: number): Promise<void> {
    const signal = this.signal;
    return new Promise((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout>;
      const onAbort = () => {
        clearTimeout(timer);
        reject(this.createAbortError());
      };

      timer = setTimeout(() => {
        if (signal) {
          signal.removeEventListener('abort', onAbort);
        }
        resolve();
      }, ms);

      if (!signal) {
        return;
      }
      signal.addEventListener('abort', onAbort, { once: true });
    });
  }

  /**
   * Fetches a single results page with abort awareness and error normalization.
   *
   * Checks {@link CollectorOptions.signal} before the fetch and races the in-flight fetch
   * against abort. Transient API retries are performed by {@link AthenaClient}, not here.
   *
   * @typeParam T - Output type produced by `rowParser`.
   * @param execution - Execution-scoped pager handle from {@link AthenaQueryResultPager.forExecution}.
   * @param rowParser - Converts each parsed row into `T`.
   * @param nextToken - Continuation token; omit on the first page.
   * @returns One page of transformed rows and pagination metadata.
   * @throws {AthenaQueryResultCollectorAbortError} When `AbortSignal` aborts (`name === 'AbortError'`).
   * @throws {Error} When the page fetch fails.
   *   Intentional `Error` subclasses (for example {@link AthenaQueryResultPagerError}, parser errors, `RangeError`)
   *   are rethrown unchanged; other rejections are normalized to `Error` with `cause`.
   */
  private async fetchPage<T>(
    execution: AthenaQueryExecutionPager,
    rowParser: RowParser<T>,
    nextToken?: string,
  ): Promise<PageResult<T>> {
    this.ensureNotAborted();
    try {
      return await this.raceWithAbort(
        execution.fetchPageWith(rowParser, nextToken),
      );
    } catch (error: unknown) {
      this.ensureNotAborted();
      throw this.normalizeError(error);
    }
  }

  /**
   * Returns whether `error` represents an abort/cancellation (not a page-fetch failure).
   *
   * Uses the AbortSignal ecosystem convention `error.name === 'AbortError'` rather than
   * `instanceof Error`, because host objects such as `DOMException` may fail `instanceof`
   * checks across Jest VM realms.
   *
   * @param error - Rejected or thrown value.
   * @returns `true` when `error` is an object whose `name` is `'AbortError'`.
   */
  private isAbortError(error: unknown): boolean {
    if (typeof error !== 'object' || error === null) {
      return false;
    }

    return (error as { name?: unknown }).name === 'AbortError';
  }

  /**
   * Converts an unknown rejection into an `Error` without losing intentional subclasses.
   *
   * - {@link AthenaQueryResultCollectorError} instances are returned as-is.
   * - AbortSignal-style errors (`error.name === 'AbortError'`, including `DOMException`) are
   *   wrapped as {@link AthenaQueryResultCollectorAbortError} with the original value in `cause`, so callers can
   *   use both `instanceof AthenaQueryResultCollectorError` and `error.name === 'AbortError'`.
   * - Other existing `Error` instances (pager {@link AthenaQueryResultPagerError}, parser errors, AWS SDK errors, and similar)
   *   are returned as-is so original `instanceof` checks keep working.
   * - Non-`Error` values are wrapped in `Error` with a derived message and `Error.cause`.
   *
   * @param error - Rejected or thrown value from the pager or AWS SDK.
   * @returns An `Error` suitable for rethrowing to callers.
   */
  private normalizeError(error: unknown): Error {
    if (error instanceof AthenaQueryResultCollectorError) {
      return error;
    }

    if (this.isAbortError(error)) {
      return new AthenaQueryResultCollectorAbortError(this.extractErrorMessage(error), { cause: error });
    }

    if (error instanceof Error) {
      return error;
    }

    if (typeof error === 'string') {
      return new Error(this.extractErrorMessage(error));
    }

    const message = this.extractErrorMessage(error);
    const normalized = new Error(message);
    if (error !== undefined) {
      (normalized as Error & { cause?: unknown }).cause = error;
    }
    return normalized;
  }

  /**
   * Derives a human-readable message from a non-`Error` rejection value.
   *
   * @param error - Rejected value that is not an `Error` instance.
   * @returns A message derived from `error`, or `'Unknown error'` when `error` is `undefined`.
   */
  private extractErrorMessage(error: unknown): string {
    if (typeof error === 'string') {
      return error;
    }

    if (typeof error === 'object' && error !== null) {
      const record = error as Record<string, unknown>;
      if (typeof record.message === 'string') {
        return record.message;
      }
      if (typeof record.Message === 'string') {
        return record.Message;
      }
    }

    if (error === undefined) {
      return 'Unknown error';
    }

    try {
      return JSON.stringify(error);
    } catch {
      return String(error);
    }
  }

  /**
   * Throws a {@link AthenaQueryResultCollectorAbortError} when {@link CollectorOptions.signal} has aborted.
   *
   * @throws {AthenaQueryResultCollectorAbortError} With `name === 'AbortError'` when the signal is aborted.
   */
  private ensureNotAborted(): void {
    if (!this.signal) {
      return;
    }

    if (!this.signal.aborted) {
      return;
    }

    throw this.createAbortError();
  }

  /**
   * Builds a {@link AthenaQueryResultCollectorAbortError} from {@link CollectorOptions.signal} reason when present.
   *
   * `name` is `AbortError` for AbortSignal ecosystem compatibility. The signal reason is
   * attached as `cause` when it is not already represented by the message alone.
   *
   * @returns An error suitable for rejection when collection is cancelled.
   */
  private createAbortError(): AthenaQueryResultCollectorAbortError {
    const reason = this.signal?.reason;

    if (reason instanceof Error) {
      return new AthenaQueryResultCollectorAbortError(reason.message, { cause: reason });
    }

    if (typeof reason === 'string') {
      return new AthenaQueryResultCollectorAbortError(reason);
    }

    if (reason !== undefined) {
      return new AthenaQueryResultCollectorAbortError('Aborted', { cause: reason });
    }

    return new AthenaQueryResultCollectorAbortError('Aborted');
  }

  /**
   * Rejects when {@link CollectorOptions.signal} aborts while `promise` is still pending.
   *
   * Does not cancel the underlying operation (for example an in-flight HTTP request)
   * unless the callee honors the same signal.
   *
   * @typeParam T - Resolved value type of `promise`.
   * @param promise - Operation to await (for example `fetchPageWith`).
   * @returns `promise` result, or rejects with {@link AthenaQueryResultCollectorAbortError} if aborted first.
   * @throws {AthenaQueryResultCollectorAbortError} With `name === 'AbortError'` when the signal aborts before `promise` settles.
   */
  private raceWithAbort<T>(promise: Promise<T>): Promise<T> {
    if (!this.signal) {
      return promise;
    }

    const signal = this.signal;
    if (signal.aborted) {
      return Promise.reject(this.createAbortError());
    }

    return new Promise<T>((resolve, reject) => {
      const onAbort = () => {
        cleanup();
        reject(this.createAbortError());
      };

      const cleanup = () => {
        signal.removeEventListener('abort', onAbort);
      };

      signal.addEventListener('abort', onAbort, { once: true });

      promise.then(
        (value) => {
          cleanup();
          resolve(value);
        },
        (error: unknown) => {
          cleanup();
          reject(this.normalizeError(error));
        },
      );
    });
  }

  /**
   * Returns the internal {@link AthenaQueryResultPager} for advanced pagination use.
   *
   * Call {@link AthenaQueryResultPager.forExecution} to obtain an
   * {@link AthenaQueryExecutionPager}, then use that handle's iterators
   * (`iterateRows`, `iteratePages`, `iteratePagesWith`) instead of
   * {@link AthenaQueryResultCollector.collect} / {@link AthenaQueryResultCollector.collectWith}.
   * Note that collector options such as `maxRows`, `onPage`, and `signal` are not
   * applied when you drive the pager yourself.
   *
   * Do not overlap execution-handle use with collector operations on the same instance.
   * Parser state is isolated per {@link AthenaQueryExecutionPager}; call
   * {@link AthenaQueryExecutionPager.reset} on a handle when you need to clear it explicitly.
   *
   * @returns The pager factory constructed with the same client and {@link PagerOptions} fields from the collector options.
   */
  getPager(): AthenaQueryResultPager {
    return this.pager;
  }
}
