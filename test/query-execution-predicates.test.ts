import { QueryExecutionState } from '@aws-sdk/client-athena';
import {
  isQueryCancelled,
  isQueryFailed,
  isQueryInProgress,
  isQuerySucceeded,
  isValidWaitIntervalMs,
  isValidWaitTimeoutMs,
  isWaitTimedOut,
  remainingWaitMs,
} from '../src/core/query-execution-predicates';

describe('isQuerySucceeded', () => {
  it.each([
    { state: QueryExecutionState.SUCCEEDED, expected: true },
    { state: QueryExecutionState.RUNNING, expected: false },
    { state: undefined, expected: false },
  ] as const)('returns $expected when state is $state', ({ state, expected }) => {
    expect(isQuerySucceeded(state)).toBe(expected);
  });
});

describe('isQueryFailed', () => {
  it.each([
    { state: QueryExecutionState.FAILED, expected: true },
    { state: QueryExecutionState.SUCCEEDED, expected: false },
    { state: undefined, expected: false },
  ] as const)('returns $expected when state is $state', ({ state, expected }) => {
    expect(isQueryFailed(state)).toBe(expected);
  });
});

describe('isQueryCancelled', () => {
  it.each([
    { state: QueryExecutionState.CANCELLED, expected: true },
    { state: QueryExecutionState.FAILED, expected: false },
    { state: undefined, expected: false },
  ] as const)('returns $expected when state is $state', ({ state, expected }) => {
    expect(isQueryCancelled(state)).toBe(expected);
  });
});

describe('isQueryInProgress', () => {
  it.each([
    { state: QueryExecutionState.QUEUED, expected: true },
    { state: QueryExecutionState.RUNNING, expected: true },
    { state: QueryExecutionState.SUCCEEDED, expected: false },
    { state: undefined, expected: false },
  ] as const)('returns $expected when state is $state', ({ state, expected }) => {
    expect(isQueryInProgress(state)).toBe(expected);
  });
});

describe('isWaitTimedOut', () => {
  it.each([
    { nowMs: 100, startedAtMs: 100, timeoutMs: 0, expected: true },
    { nowMs: 100, startedAtMs: 100, timeoutMs: 1, expected: false },
    { nowMs: 101, startedAtMs: 100, timeoutMs: 1, expected: true },
  ] as const)(
    'returns $expected when now=$nowMs started=$startedAtMs timeout=$timeoutMs',
    ({ nowMs, startedAtMs, timeoutMs, expected }) => {
      expect(isWaitTimedOut(nowMs, startedAtMs, timeoutMs)).toBe(expected);
    },
  );
});

describe('remainingWaitMs', () => {
  it.each([
    { nowMs: 100, startedAtMs: 100, timeoutMs: 40, expected: 40 },
    { nowMs: 130, startedAtMs: 100, timeoutMs: 40, expected: 10 },
    { nowMs: 150, startedAtMs: 100, timeoutMs: 40, expected: 0 },
  ] as const)(
    'returns $expected when now=$nowMs started=$startedAtMs timeout=$timeoutMs',
    ({ nowMs, startedAtMs, timeoutMs, expected }) => {
      expect(remainingWaitMs(nowMs, startedAtMs, timeoutMs)).toBe(expected);
    },
  );
});

describe('isValidWaitTimeoutMs', () => {
  it.each([
    { waitTimeoutMs: undefined, expected: true },
    { waitTimeoutMs: 0, expected: true },
    { waitTimeoutMs: 1, expected: true },
    { waitTimeoutMs: -1, expected: false },
    { waitTimeoutMs: 1.5, expected: false },
    { waitTimeoutMs: Number.NaN, expected: false },
    { waitTimeoutMs: Number.POSITIVE_INFINITY, expected: false },
  ] as const)('returns $expected when waitTimeoutMs=$waitTimeoutMs', ({ waitTimeoutMs, expected }) => {
    expect(isValidWaitTimeoutMs(waitTimeoutMs)).toBe(expected);
  });
});

describe('isValidWaitIntervalMs', () => {
  it.each([
    { waitIntervalMs: undefined, expected: true },
    { waitIntervalMs: 1, expected: true },
    { waitIntervalMs: 0, expected: false },
    { waitIntervalMs: -1, expected: false },
    { waitIntervalMs: 1.5, expected: false },
    { waitIntervalMs: Number.NaN, expected: false },
  ] as const)('returns $expected when waitIntervalMs=$waitIntervalMs', ({ waitIntervalMs, expected }) => {
    expect(isValidWaitIntervalMs(waitIntervalMs)).toBe(expected);
  });
});
