/**
 * Optional constructor options for {@link AthenaQueryResultCollectorError}.
 *
 * Typed locally because this project compiles against ES2020, which does not include `ErrorOptions`.
 */
export interface CollectorErrorOptions {
  cause?: unknown;
}

/**
 * Base error thrown by {@link AthenaQueryResultCollector}.
 *
 * Collector-originated failures share this type so callers can use
 * `instanceof AthenaQueryResultCollectorError` and branch on {@link AthenaQueryResultCollectorError.code}.
 *
 * Pager, parser, and AWS SDK errors are **not** wrapped in this class when they are already
 * `Error` instances; they are rethrown unchanged so original `instanceof` checks keep working.
 */
export abstract class AthenaQueryResultCollectorError extends Error {
  override readonly name: string = 'AthenaQueryResultCollectorError';
  abstract readonly code: string;
  readonly cause?: unknown;

  protected constructor(message: string, options?: CollectorErrorOptions) {
    super(message);
    Object.setPrototypeOf(this, AthenaQueryResultCollectorError.prototype);
    if (options?.cause !== undefined) {
      this.cause = options.cause;
    }
  }
}

/**
 * Thrown when a second collector operation starts while another is still in flight
 * on the same {@link AthenaQueryResultCollector} instance.
 */
export class AthenaQueryResultCollectorConcurrentUseError extends AthenaQueryResultCollectorError {
  override readonly name: string = 'AthenaQueryResultCollectorConcurrentUseError';
  readonly code = 'CONCURRENT_USE' as const;

  /**
   * @param activeOperation - The operation already running (`collect`, `stream`, or `processBatches`).
   */
  constructor(activeOperation: string) {
    super(
      `AthenaQueryResultCollector is already running ${activeOperation}; `
      + 'use one operation at a time per instance or create a separate collector.',
    );
    Object.setPrototypeOf(this, AthenaQueryResultCollectorConcurrentUseError.prototype);
  }
}

/**
 * Thrown when collection is cancelled via {@link AbortSignal}.
 *
 * `name` is always `AbortError` (not the class name) so this remains compatible with
 * AbortSignal ecosystem checks (`error.name === 'AbortError'`), including `DOMException`
 * AbortErrors from other layers that are normalized with the original value in
 * {@link Error.cause}.
 */
export class AthenaQueryResultCollectorAbortError extends AthenaQueryResultCollectorError {
  override readonly name: string = 'AbortError';
  readonly code = 'ABORT' as const;

  /**
   * @param message - Abort reason text.
   * @param options - Optional options (for example `{ cause }` for the original abort value).
   */
  constructor(message: string = 'Aborted', options?: CollectorErrorOptions) {
    super(message, options);
    Object.setPrototypeOf(this, AthenaQueryResultCollectorAbortError.prototype);
  }
}

/**
 * Thrown when `maxRows` is set to a value that is not a non-negative integer.
 *
 * `maxRows` on the error is the rejected value. Omitted `maxRows` is unlimited and does not throw.
 */
export class AthenaQueryResultCollectorInvalidMaxRowsError extends AthenaQueryResultCollectorError {
  override readonly name: string = 'AthenaQueryResultCollectorInvalidMaxRowsError';
  readonly code = 'INVALID_MAX_ROWS' as const;
  /**
   * The rejected `maxRows` value.
   */
  readonly maxRows: number;

  /**
   * @param maxRows - Value that failed validation.
   */
  constructor(maxRows: number) {
    super('maxRows must be a non-negative integer when specified.');
    this.maxRows = maxRows;
    Object.setPrototypeOf(this, AthenaQueryResultCollectorInvalidMaxRowsError.prototype);
  }
}

const describeInvalidWait = (field: 'waitTimeoutMs' | 'waitIntervalMs'): string => {
  if (field === 'waitTimeoutMs') {
    return 'waitTimeoutMs must be an integer greater than or equal to 0.';
  }

  return 'waitIntervalMs must be an integer greater than or equal to 1.';
};

const describeObservedState = (state: string | undefined): string => {
  if (state === undefined) {
    return 'undefined';
  }

  return state;
};

const describeTerminalQuery = (
  state: 'FAILED' | 'CANCELLED',
  queryExecutionId: string,
  stateChangeReason: string | undefined,
): string => {
  const base = `Query execution ${queryExecutionId} is ${state}, expected SUCCEEDED.`;
  if (stateChangeReason === undefined || stateChangeReason.length === 0) {
    return base;
  }

  return `${base} ${stateChangeReason}`;
};

/**
 * Thrown when a per-call wait option is not a usable integer.
 *
 * `waitTimeoutMs` must be an integer greater than or equal to 0.
 * `waitIntervalMs` must be an integer greater than or equal to 1.
 */
export class AthenaQueryResultCollectorInvalidWaitError extends AthenaQueryResultCollectorError {
  override readonly name: string = 'AthenaQueryResultCollectorInvalidWaitError';
  readonly code = 'INVALID_WAIT' as const;
  /**
   * The wait option that failed validation.
   */
  readonly field: 'waitTimeoutMs' | 'waitIntervalMs';

  /**
   * @param field - `waitTimeoutMs` or `waitIntervalMs`.
   */
  constructor(field: 'waitTimeoutMs' | 'waitIntervalMs') {
    super(describeInvalidWait(field));
    this.field = field;
    Object.setPrototypeOf(this, AthenaQueryResultCollectorInvalidWaitError.prototype);
  }
}

/**
 * Thrown when Athena reports the query execution as `FAILED`.
 */
export class AthenaQueryResultCollectorQueryFailedError extends AthenaQueryResultCollectorError {
  override readonly name: string = 'AthenaQueryResultCollectorQueryFailedError';
  readonly code = 'QUERY_FAILED' as const;
  /**
   * Athena query execution identifier that failed.
   */
  readonly queryExecutionId: string;
  /**
   * Athena `StateChangeReason`, when Athena sent one.
   */
  readonly stateChangeReason: string | undefined;

  /**
   * @param queryExecutionId - Execution that failed.
   * @param stateChangeReason - Athena reason, when present.
   */
  constructor(queryExecutionId: string, stateChangeReason: string | undefined) {
    super(describeTerminalQuery('FAILED', queryExecutionId, stateChangeReason));
    this.queryExecutionId = queryExecutionId;
    this.stateChangeReason = stateChangeReason;
    Object.setPrototypeOf(this, AthenaQueryResultCollectorQueryFailedError.prototype);
  }
}

/**
 * Thrown when Athena reports the query execution as `CANCELLED`.
 */
export class AthenaQueryResultCollectorQueryCancelledError extends AthenaQueryResultCollectorError {
  override readonly name: string = 'AthenaQueryResultCollectorQueryCancelledError';
  readonly code = 'QUERY_CANCELLED' as const;
  /**
   * Athena query execution identifier that was cancelled.
   */
  readonly queryExecutionId: string;
  /**
   * Athena `StateChangeReason`, when Athena sent one.
   */
  readonly stateChangeReason: string | undefined;

  /**
   * @param queryExecutionId - Execution that was cancelled.
   * @param stateChangeReason - Athena reason, when present.
   */
  constructor(queryExecutionId: string, stateChangeReason: string | undefined) {
    super(describeTerminalQuery('CANCELLED', queryExecutionId, stateChangeReason));
    this.queryExecutionId = queryExecutionId;
    this.stateChangeReason = stateChangeReason;
    Object.setPrototypeOf(this, AthenaQueryResultCollectorQueryCancelledError.prototype);
  }
}

/**
 * Thrown when the query is still `QUEUED` or `RUNNING` after the wait timeout.
 */
export class AthenaQueryResultCollectorQueryWaitTimeoutError extends AthenaQueryResultCollectorError {
  override readonly name: string = 'AthenaQueryResultCollectorQueryWaitTimeoutError';
  readonly code = 'QUERY_WAIT_TIMEOUT' as const;
  /**
   * Athena query execution identifier that did not succeed in time.
   */
  readonly queryExecutionId: string;
  /**
   * Last `QueryExecution.Status.State` Athena returned.
   */
  readonly state: string | undefined;
  /**
   * Timeout that elapsed, in milliseconds.
   */
  readonly waitTimeoutMs: number;

  /**
   * @param queryExecutionId - Execution that was still in progress.
   * @param state - Last observed state.
   * @param waitTimeoutMs - Allowed wait, in milliseconds.
   */
  constructor(queryExecutionId: string, state: string | undefined, waitTimeoutMs: number) {
    const actual = describeObservedState(state);
    super(
      `Query execution ${queryExecutionId} is ${actual}, expected SUCCEEDED within ${waitTimeoutMs} ms.`,
    );
    this.queryExecutionId = queryExecutionId;
    this.state = state;
    this.waitTimeoutMs = waitTimeoutMs;
    Object.setPrototypeOf(this, AthenaQueryResultCollectorQueryWaitTimeoutError.prototype);
  }
}

/**
 * Thrown when Athena omits the query state or returns a state this collector does not wait on.
 *
 * `SUCCEEDED`, `FAILED`, `CANCELLED`, `QUEUED`, and `RUNNING` are the states this collector handles.
 */
export class AthenaQueryResultCollectorUnexpectedQueryStateError extends AthenaQueryResultCollectorError {
  override readonly name: string = 'AthenaQueryResultCollectorUnexpectedQueryStateError';
  readonly code = 'UNEXPECTED_QUERY_STATE' as const;
  /**
   * Athena query execution identifier whose state could not be handled.
   */
  readonly queryExecutionId: string;
  /**
   * `QueryExecution.Status.State` when Athena sent a string, otherwise `undefined`.
   */
  readonly state: string | undefined;

  /**
   * @param queryExecutionId - Execution whose state was missing or unrecognized.
   * @param state - Observed state, or `undefined` when Athena omitted it.
   */
  constructor(queryExecutionId: string, state: string | undefined) {
    super(
      `Query execution ${queryExecutionId} is ${describeObservedState(state)}, expected SUCCEEDED.`,
    );
    this.queryExecutionId = queryExecutionId;
    this.state = state;
    Object.setPrototypeOf(this, AthenaQueryResultCollectorUnexpectedQueryStateError.prototype);
  }
}
