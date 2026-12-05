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
} from '../src';

describe('AthenaQueryResultCollectorError hierarchy', () => {
  it('makes AthenaQueryResultCollectorConcurrentUseError a typed collector error', () => {
    const error = new AthenaQueryResultCollectorConcurrentUseError('collect');

    expect(error).toBeInstanceOf(Error);
    expect(error).toBeInstanceOf(AthenaQueryResultCollectorError);
    expect(error).toBeInstanceOf(AthenaQueryResultCollectorConcurrentUseError);
    expect(error.name).toBe('AthenaQueryResultCollectorConcurrentUseError');
    expect(error.code).toBe('CONCURRENT_USE');
    expect(error.message).toContain('already running collect');
  });

  it('uses AbortError name on AthenaQueryResultCollectorAbortError for AbortSignal compatibility', () => {
    const cause = new Error('timeout exceeded');
    const error = new AthenaQueryResultCollectorAbortError('timeout exceeded', { cause });

    expect(error).toBeInstanceOf(Error);
    expect(error).toBeInstanceOf(AthenaQueryResultCollectorError);
    expect(error).toBeInstanceOf(AthenaQueryResultCollectorAbortError);
    expect(error.name).toBe('AbortError');
    expect(error.code).toBe('ABORT');
    expect(error.message).toBe('timeout exceeded');
    expect(error.cause).toBe(cause);
  });

  it('makes AthenaQueryResultCollectorInvalidMaxRowsError a typed collector error', () => {
    const error = new AthenaQueryResultCollectorInvalidMaxRowsError(-1);

    expect(error).toBeInstanceOf(Error);
    expect(error).toBeInstanceOf(AthenaQueryResultCollectorError);
    expect(error).toBeInstanceOf(AthenaQueryResultCollectorInvalidMaxRowsError);
    expect(error.name).toBe('AthenaQueryResultCollectorInvalidMaxRowsError');
    expect(error.code).toBe('INVALID_MAX_ROWS');
    expect(error.maxRows).toBe(-1);
    expect(error.message).toBe('maxRows must be a non-negative integer when specified.');
  });

  it('makes AthenaQueryResultCollectorInvalidWaitError a typed collector error', () => {
    const timeout = new AthenaQueryResultCollectorInvalidWaitError('waitTimeoutMs');
    const interval = new AthenaQueryResultCollectorInvalidWaitError('waitIntervalMs');

    expect(timeout).toBeInstanceOf(AthenaQueryResultCollectorError);
    expect(timeout.code).toBe('INVALID_WAIT');
    expect(timeout.field).toBe('waitTimeoutMs');
    expect(timeout.message).toBe('waitTimeoutMs must be an integer greater than or equal to 0.');
    expect(interval.field).toBe('waitIntervalMs');
    expect(interval.message).toBe('waitIntervalMs must be an integer greater than or equal to 1.');
  });

  it('makes query state errors typed collector errors', () => {
    const failed = new AthenaQueryResultCollectorQueryFailedError('exec-1', '');
    const cancelled = new AthenaQueryResultCollectorQueryCancelledError('exec-1', 'stopped');
    const timeout = new AthenaQueryResultCollectorQueryWaitTimeoutError('exec-1', undefined, 0);
    const unexpected = new AthenaQueryResultCollectorUnexpectedQueryStateError('exec-1', 'PENDING');

    expect(failed).toBeInstanceOf(AthenaQueryResultCollectorError);
    expect(failed.code).toBe('QUERY_FAILED');
    expect(failed.stateChangeReason).toBe('');
    expect(failed.message).toBe('Query execution exec-1 is FAILED, expected SUCCEEDED.');
    expect(cancelled.code).toBe('QUERY_CANCELLED');
    expect(cancelled.stateChangeReason).toBe('stopped');
    expect(cancelled.message).toBe('Query execution exec-1 is CANCELLED, expected SUCCEEDED. stopped');
    expect(timeout.code).toBe('QUERY_WAIT_TIMEOUT');
    expect(timeout.state).toBeUndefined();
    expect(timeout.waitTimeoutMs).toBe(0);
    expect(timeout.message).toBe('Query execution exec-1 is undefined, expected SUCCEEDED within 0 ms.');
    expect(unexpected.code).toBe('UNEXPECTED_QUERY_STATE');
    expect(unexpected.state).toBe('PENDING');
    expect(unexpected.message).toBe('Query execution exec-1 is PENDING, expected SUCCEEDED.');
  });

  it('defaults AthenaQueryResultCollectorAbortError message to Aborted', () => {
    const error = new AthenaQueryResultCollectorAbortError();

    expect(error.message).toBe('Aborted');
    expect(error.name).toBe('AbortError');
  });
});
