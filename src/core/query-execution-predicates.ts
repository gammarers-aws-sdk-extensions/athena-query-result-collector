import { QueryExecutionState } from '@aws-sdk/client-athena';

/**
 * Returns whether an Athena query execution state is `SUCCEEDED`.
 *
 * @param state - `QueryExecution.Status.State`, when Athena sent one.
 * @returns `true` when `state` is `SUCCEEDED`.
 */
export const isQuerySucceeded = (state: string | undefined): boolean => {
  return state === QueryExecutionState.SUCCEEDED;
};

/**
 * Returns whether an Athena query execution state is `FAILED`.
 *
 * @param state - `QueryExecution.Status.State`, when Athena sent one.
 * @returns `true` when `state` is `FAILED`.
 */
export const isQueryFailed = (state: string | undefined): boolean => {
  return state === QueryExecutionState.FAILED;
};

/**
 * Returns whether an Athena query execution state is `CANCELLED`.
 *
 * @param state - `QueryExecution.Status.State`, when Athena sent one.
 * @returns `true` when `state` is `CANCELLED`.
 */
export const isQueryCancelled = (state: string | undefined): boolean => {
  return state === QueryExecutionState.CANCELLED;
};

/**
 * Returns whether an Athena query execution state can still become `SUCCEEDED`.
 *
 * `QUEUED` and `RUNNING` are the only states this collector waits on.
 *
 * @param state - `QueryExecution.Status.State`, when Athena sent one.
 * @returns `true` when `state` is `QUEUED` or `RUNNING`.
 */
export const isQueryInProgress = (state: string | undefined): boolean => {
  return state === QueryExecutionState.QUEUED || state === QueryExecutionState.RUNNING;
};

/**
 * Returns whether the query-state wait has used its full timeout.
 *
 * A timeout of `0` is elapsed as soon as `nowMs` is at or after `startedAtMs`.
 *
 * @param nowMs - Current time in milliseconds.
 * @param startedAtMs - Time when the wait started, in milliseconds.
 * @param timeoutMs - Allowed wait, in milliseconds.
 * @returns `true` when `nowMs - startedAtMs` is at least `timeoutMs`.
 */
export const isWaitTimedOut = (
  nowMs: number,
  startedAtMs: number,
  timeoutMs: number,
): boolean => {
  return nowMs - startedAtMs >= timeoutMs;
};

/**
 * Returns the milliseconds left in a query-state wait.
 *
 * @param nowMs - Current time in milliseconds.
 * @param startedAtMs - Time when the wait started, in milliseconds.
 * @param timeoutMs - Allowed wait, in milliseconds.
 * @returns `0` when the timeout has already elapsed, otherwise the remaining time.
 */
export const remainingWaitMs = (
  nowMs: number,
  startedAtMs: number,
  timeoutMs: number,
): number => {
  return Math.max(timeoutMs - (nowMs - startedAtMs), 0);
};

/**
 * Returns whether `waitTimeoutMs` is omitted or an integer greater than or equal to 0.
 *
 * @param waitTimeoutMs - Caller timeout, or `undefined` when the collector default applies.
 * @returns `true` when the value may be used for a query-state wait.
 */
export const isValidWaitTimeoutMs = (waitTimeoutMs: number | undefined): boolean => {
  if (waitTimeoutMs === undefined) {
    return true;
  }

  return Number.isInteger(waitTimeoutMs) && waitTimeoutMs >= 0;
};

/**
 * Returns whether `waitIntervalMs` is omitted or an integer greater than or equal to 1.
 *
 * @param waitIntervalMs - Caller interval, or `undefined` when the collector default applies.
 * @returns `true` when the value may be used between `GetQueryExecution` calls.
 */
export const isValidWaitIntervalMs = (waitIntervalMs: number | undefined): boolean => {
  if (waitIntervalMs === undefined) {
    return true;
  }

  return Number.isInteger(waitIntervalMs) && waitIntervalMs >= 1;
};
