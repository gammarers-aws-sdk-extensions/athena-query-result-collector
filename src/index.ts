export {
  AthenaQueryResultCollector,
  CollectionTruncation,
  type CollectResult,
  type CollectionCompletion,
  type CollectorOptions,
  type QueryWaitOptions,
} from './collector';

export {
  AthenaQueryResultCollectorError,
  AthenaQueryResultCollectorAbortError,
  AthenaQueryResultCollectorConcurrentUseError,
  AthenaQueryResultCollectorInvalidMaxRowsError,
  AthenaQueryResultCollectorInvalidWaitError,
  AthenaQueryResultCollectorQueryCancelledError,
  AthenaQueryResultCollectorQueryFailedError,
  AthenaQueryResultCollectorQueryWaitTimeoutError,
  AthenaQueryResultCollectorUnexpectedQueryStateError,
  type CollectorErrorOptions,
} from './core/errors';

export {
  AthenaQueryExecutionPager,
  AthenaQueryResultPager,
  AthenaQueryResultPagerConcurrentAccessError,
  AthenaQueryResultPagerEmptyQueryExecutionIdError,
  AthenaQueryResultPagerError,
  AthenaQueryResultPagerInvalidMaxResultsError,
} from 'athena-query-result-pager';

/** Re-exports pager and parser types from `athena-query-result-pager`. */
export type {
  HeaderRowDecision,
  PageResult,
  PagerOptions,
  ParsedRow,
  ParseResultSetOptions,
  RowParser,
} from 'athena-query-result-pager';
export { QueryResultType } from 'athena-query-result-pager';
