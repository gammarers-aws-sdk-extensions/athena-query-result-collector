import { AthenaClient, GetQueryExecutionCommand } from '@aws-sdk/client-athena';
import { AthenaQueryResultPager } from 'athena-query-result-pager';
import {
  AthenaQueryResultCollector,
  AthenaQueryResultCollectorError,
  AthenaQueryResultCollectorAbortError,
  AthenaQueryResultCollectorConcurrentUseError,
  AthenaQueryResultCollectorInvalidMaxRowsError,
  AthenaQueryResultCollectorInvalidWaitError,
  AthenaQueryResultCollectorQueryCancelledError,
  AthenaQueryResultCollectorQueryFailedError,
  AthenaQueryResultCollectorQueryWaitTimeoutError,
  AthenaQueryResultCollectorUnexpectedQueryStateError,
  AthenaQueryResultPagerError,
  AthenaQueryResultPagerInvalidMaxResultsError,
  CollectionTruncation,
  type PageResult,
  type ParsedRow,
} from '../src';
import { hasMorePages } from '../src/core/page-predicates';

const mockFetchPageWith = jest.fn();
const mockForExecution = jest.fn();
const mockSend = jest.fn();

const executionHandle = {
  fetchPageWith: mockFetchPageWith,
  async *iteratePagesWith<T>(
    this: { fetchPageWith: typeof mockFetchPageWith },
    rowParser: (row: unknown) => T,
  ): AsyncGenerator<PageResult<T>> {
    let nextToken: string | undefined;
    do {
      const page = await this.fetchPageWith(rowParser, nextToken);
      yield page;
      nextToken = page.nextToken;
    } while (hasMorePages(nextToken));
  },
  async *iterateRows<T>(
    this: {
      iteratePagesWith: (
        rowParser: (row: unknown) => T,
      ) => AsyncGenerator<PageResult<T>>;
    },
    rowParser: (row: unknown) => T,
  ): AsyncGenerator<T> {
    for await (const page of this.iteratePagesWith(rowParser)) {
      for (const row of page.rows) {
        yield row;
      }
    }
  },
};

const MockAthenaQueryResultPager = AthenaQueryResultPager as jest.MockedClass<typeof AthenaQueryResultPager>;

const readStream = async (
  generator: AsyncGenerator<ParsedRow>,
): Promise<{ rows: ParsedRow[]; completion: unknown }> => {
  const rows: ParsedRow[] = [];
  let step = await generator.next();
  while (!step.done) {
    rows.push(step.value);
    step = await generator.next();
  }
  return { rows, completion: step.value };
};

jest.mock('athena-query-result-pager', () => {
  const actual = jest.requireActual<typeof import('athena-query-result-pager')>('athena-query-result-pager');
  return {
    ...actual,
    AthenaQueryResultPager: jest.fn().mockImplementation(() => ({
      forExecution: mockForExecution,
    })),
  };
});

describe('AthenaQueryResultCollector', () => {
  const mockClient = { send: mockSend } as unknown as AthenaClient;
  const queryExecutionId = 'query-id-123';

  beforeEach(() => {
    // clearAllMocks does not reset mock implementations; we want isolation between tests
    mockFetchPageWith.mockReset();
    mockForExecution.mockReset();
    mockSend.mockReset();
    mockSend.mockResolvedValue({
      QueryExecution: {
        Status: {
          State: 'SUCCEEDED',
        },
      },
    });
    mockForExecution.mockImplementation(() => executionHandle);
    MockAthenaQueryResultPager.mockClear();
  });

  describe('constructor', () => {
    it('should create an instance with client and options', () => {
      const collector = new AthenaQueryResultCollector(mockClient);
      expect(collector).toBeDefined();
      expect(collector.getPager()).toBeDefined();
    });

    it('should collect when options are omitted', async () => {
      const collector = new AthenaQueryResultCollector(mockClient);
      mockFetchPageWith.mockResolvedValue({ rows: [], rowCount: 0 });
      await collector.collect(queryExecutionId);
      expect(mockForExecution).toHaveBeenCalledWith(queryExecutionId);
    });

    it('should pass only PagerOptions fields to AthenaQueryResultPager', () => {
      const parseResultSetOptions = { skipHeaderRow: true as const };
      const signal = new AbortController().signal;

      new AthenaQueryResultCollector(mockClient, {
        maxResults: 500,
        parseResultSetOptions,
        maxRows: 100,
        signal,
      });

      expect(MockAthenaQueryResultPager).toHaveBeenCalledWith(mockClient, {
        maxResults: 500,
        parseResultSetOptions,
      });
    });

    it('should forward queryResultType to pager when provided', () => {
      new AthenaQueryResultCollector(mockClient, {
        queryResultType: 'DATA_MANIFEST' as unknown as import('@aws-sdk/client-athena').QueryResultType,
      });

      expect(MockAthenaQueryResultPager).toHaveBeenCalledWith(mockClient, {
        queryResultType: 'DATA_MANIFEST',
      });
    });

    it.each([
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
    ])('should reject maxRows %p before creating a pager', (maxRows) => {
      const construct = () => new AthenaQueryResultCollector(mockClient, { maxRows });

      expect(construct).toThrow(AthenaQueryResultCollectorInvalidMaxRowsError);

      try {
        construct();
      } catch (error) {
        expect(error).toBeInstanceOf(AthenaQueryResultCollectorError);
        const invalid = error as AthenaQueryResultCollectorInvalidMaxRowsError;
        expect(invalid.code).toBe('INVALID_MAX_ROWS');
        expect(invalid.name).toBe('AthenaQueryResultCollectorInvalidMaxRowsError');
        expect(invalid.message).toBe('maxRows must be a non-negative integer when specified.');
        expect(invalid.maxRows).toEqual(maxRows);
      }

      expect(MockAthenaQueryResultPager).not.toHaveBeenCalled();
      expect(mockForExecution).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });
  });

  describe('getPager', () => {
    it('should return the internal Pager instance', () => {
      const collector = new AthenaQueryResultCollector(mockClient);
      const pager = collector.getPager();
      expect(pager).toBeDefined();
      expect(pager.forExecution).toBe(mockForExecution);
    });
  });

  describe('collect', () => {
    it('should return results for a single page as-is', async () => {
      const rows = [
        { col1: 'a', col2: '1' },
        { col1: 'b', col2: '2' },
      ];
      mockFetchPageWith.mockResolvedValueOnce({
        rows,
        rowCount: rows.length,
      });

      const collector = new AthenaQueryResultCollector(mockClient);
      const result = await collector.collect(queryExecutionId);

      expect(result.rows).toEqual(rows);
      expect(result.totalRows).toBe(2);
      expect(result.pageCount).toBe(1);
      expect(result.truncated).toBe(false);
      expect(mockForExecution).toHaveBeenCalledWith(queryExecutionId);
      expect(mockFetchPageWith).toHaveBeenCalledWith(expect.any(Function), undefined);
    });

    it('should fetch multiple pages via nextToken and return all rows', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ x: 1 }],
          nextToken: 'token1',
          rowCount: 1,
        })
        .mockResolvedValueOnce({
          rows: [{ x: 2 }],
          rowCount: 1,
        });

      const collector = new AthenaQueryResultCollector(mockClient);
      const result = await collector.collect(queryExecutionId);

      expect(result.rows).toEqual([{ x: 1 }, { x: 2 }]);
      expect(result.totalRows).toBe(2);
      expect(result.pageCount).toBe(2);
      expect(result.truncated).toBe(false);
      expect(mockForExecution).toHaveBeenCalledWith(queryExecutionId);
      expect(mockFetchPageWith).toHaveBeenNthCalledWith(1, expect.any(Function), undefined);
      expect(mockFetchPageWith).toHaveBeenNthCalledWith(2, expect.any(Function), 'token1');
    });

    it('should call reset before collect runs', async () => {
      mockFetchPageWith.mockResolvedValueOnce({ rows: [], rowCount: 0 });
      const collector = new AthenaQueryResultCollector(mockClient);
      await collector.collect(queryExecutionId);
      expect(mockForExecution).toHaveBeenCalledWith(queryExecutionId);
    });
  });

  describe('collectWith', () => {
    it('should return rows transformed by rowParser', async () => {
      const rawRows = [{ name: 'foo' }, { name: 'bar' }];
      mockFetchPageWith.mockImplementation((rowParser: (r: Record<string, string>) => unknown) =>
        Promise.resolve({
          rows: rawRows.map((r) => rowParser(r)),
          rowCount: 2,
          pageIndex: 0,
          cumulativeRowCount: 2,
        } as PageResult<unknown>),
      );

      const collector = new AthenaQueryResultCollector(mockClient);
      const result = await collector.collectWith(queryExecutionId, (row) => ({
        label: (row as { name: string }).name.toUpperCase(),
      }));

      expect(result.rows).toEqual([{ label: 'FOO' }, { label: 'BAR' }]);
      expect(result.totalRows).toBe(2);
      expect(result.pageCount).toBe(1);
      expect(result.truncated).toBe(false);
    });
  });

  describe('maxRows', () => {
    it('should truncate when exceeding maxRows in collect and set truncated to true', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ i: 1 }, { i: 2 }, { i: 3 }],
          nextToken: 't',
          rowCount: 3,
        })
        .mockResolvedValueOnce({
          rows: [{ i: 4 }, { i: 5 }],
          rowCount: 2,
        });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 4 });
      const result = await collector.collect(queryExecutionId);

      expect(result.rows).toHaveLength(4);
      expect(result.rows.map((r: ParsedRow) => r.i)).toEqual([1, 2, 3, 4]);
      expect(result.totalRows).toBe(4);
      expect(result.truncated).toBe(true);
      expect(result.pageCount).toBe(2);
    });

    it('should set truncated to false when the last page ends exactly at maxRows', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ i: 1 }, { i: 2 }],
          nextToken: 't',
          rowCount: 2,
        })
        .mockResolvedValueOnce({
          rows: [{ i: 3 }, { i: 4 }],
          rowCount: 2,
        });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 4 });
      const result = await collector.collect(queryExecutionId);

      expect(result.rows.map((r: ParsedRow) => r.i)).toEqual([1, 2, 3, 4]);
      expect(result.totalRows).toBe(4);
      expect(result.truncated).toBe(false);
      expect(result.pageCount).toBe(2);
    });

    it('should set truncated when maxRows is met and a continuation token remains', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ i: 1 }, { i: 2 }],
        nextToken: 't',
        rowCount: 2,
      });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2 });
      const result = await collector.collect(queryExecutionId);

      expect(result.rows.map((r: ParsedRow) => r.i)).toEqual([1, 2]);
      expect(result.truncated).toBe(true);
      expect(result.pageCount).toBe(1);
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should set truncated when the page is longer than the remaining budget and has no continuation token', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ i: 1 }, { i: 2 }, { i: 3 }],
        rowCount: 3,
      });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2 });
      const result = await collector.collect(queryExecutionId);

      expect(result.rows.map((r: ParsedRow) => r.i)).toEqual([1, 2]);
      expect(result.truncated).toBe(true);
      expect(result.pageCount).toBe(1);
    });

    it('should not fetch when maxRows is 0 in collect and report truncation', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ i: 1 }],
        nextToken: 't',
        rowCount: 1,
      });

      const onPage = jest.fn();
      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 0, onPage });
      const result = await collector.collect(queryExecutionId);

      expect(mockSend).toHaveBeenCalledTimes(1);
      expect(mockForExecution).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
      expect(onPage).not.toHaveBeenCalled();
      expect(result).toEqual({
        rows: [],
        totalRows: 0,
        pageCount: 0,
        truncated: true,
      });
    });

    it('should not fetch when maxRows is 0 in collectWith', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ i: 1 }],
        rowCount: 1,
      });

      const rowParser = jest.fn((row: ParsedRow) => row);
      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 0 });
      const result = await collector.collectWith(queryExecutionId, rowParser);

      expect(mockSend).toHaveBeenCalledTimes(1);
      expect(mockForExecution).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
      expect(rowParser).not.toHaveBeenCalled();
      expect(result).toEqual({
        rows: [],
        totalRows: 0,
        pageCount: 0,
        truncated: true,
      });
    });

    it('should not fetch when maxRows is 0 in stream', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ v: 1 }],
        nextToken: 't',
        rowCount: 1,
      });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 0 });
      const yielded: ParsedRow[] = [];
      for await (const row of collector.stream(queryExecutionId, (r) => r)) {
        yielded.push(row);
      }

      expect(yielded).toEqual([]);
      expect(mockSend).toHaveBeenCalledTimes(1);
      expect(mockForExecution).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();

      const { rows, completion } = await readStream(
        collector.stream(queryExecutionId, (r) => r),
      );
      expect(rows).toEqual([]);
      expect(completion).toEqual({ totalRows: 0, pageCount: 0, truncated: true });
    });

    it('should stop yielding when maxRows is exceeded in stream', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ v: 1 }, { v: 2 }, { v: 3 }],
        rowCount: 3,
      });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2 });
      const { rows, completion } = await readStream(collector.stream(queryExecutionId, (r) => r));

      expect(rows).toEqual([{ v: 1 }, { v: 2 }]);
      expect(completion).toEqual({ totalRows: 2, pageCount: 1, truncated: true });
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should break the loop when maxRows is reached in processBatches', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ a: 1 }, { a: 2 }],
          nextToken: 't',
          rowCount: 2,
        })
        .mockResolvedValueOnce({
          rows: [{ a: 3 }, { a: 4 }],
          rowCount: 2,
        });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 3 });
      const batches: ParsedRow[][] = [];
      const result = await collector.processBatches(
        queryExecutionId,
        (r) => r,
        (rows) => { batches.push(rows); },
      );

      expect(batches).toHaveLength(2);
      expect(batches[0]).toHaveLength(2);
      expect(batches[1]).toHaveLength(1);
      expect(batches[1]).toEqual([{ a: 3 }]);
      expect(result).toEqual({ totalRows: 3, pageCount: 2, truncated: true });
    });
  });

  describe('onPage', () => {
    it('should invoke onPage callback after each page is fetched', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ n: 1 }],
          nextToken: 't',
          rowCount: 1,
        })
        .mockResolvedValueOnce({
          rows: [{ n: 2 }],
          rowCount: 1,
        });

      const onPage = jest.fn();
      const collector = new AthenaQueryResultCollector(mockClient, { onPage });
      await collector.collect(queryExecutionId);

      expect(onPage).toHaveBeenCalledTimes(2);
      expect(onPage).toHaveBeenNthCalledWith(
        1,
        expect.objectContaining({ rows: [{ n: 1 }], nextToken: 't' }),
        1,
        CollectionTruncation.NotTruncated,
      );
      expect(onPage).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ rows: [{ n: 2 }] }),
        2,
        CollectionTruncation.NotTruncated,
      );
    });

    it('should invoke onPage with kept rows when the first page reaches maxRows', async () => {
      const page = {
        rows: [{ i: 1 }, { i: 2 }, { i: 3 }],
        nextToken: 't',
        rowCount: 3,
      };
      mockFetchPageWith.mockResolvedValueOnce(page);

      const onPage = jest.fn();
      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2, onPage });
      const result = await collector.collect(queryExecutionId);

      expect(result.rows).toEqual([{ i: 1 }, { i: 2 }]);
      expect(result.truncated).toBe(true);
      expect(result.pageCount).toBe(1);
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
      expect(page.rows).toHaveLength(3);
      expect(onPage).toHaveBeenCalledTimes(1);
      expect(onPage).toHaveBeenCalledWith(
        expect.objectContaining({
          rows: [{ i: 1 }, { i: 2 }],
          rowCount: 2,
          nextToken: 't',
        }),
        2,
        CollectionTruncation.Truncated,
      );
    });

    it('should invoke onPage with truncated false when the page ends exactly at maxRows', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ i: 1 }, { i: 2 }],
        rowCount: 2,
      });

      const onPage = jest.fn();
      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2, onPage });
      const result = await collector.collect(queryExecutionId);

      expect(result.truncated).toBe(false);
      expect(result.rows).toEqual([{ i: 1 }, { i: 2 }]);
      expect(onPage).toHaveBeenCalledTimes(1);
      expect(onPage).toHaveBeenCalledWith(
        expect.objectContaining({ rows: [{ i: 1 }, { i: 2 }], rowCount: 2 }),
        2,
        CollectionTruncation.NotTruncated,
      );
    });

    it('should invoke onPage for the page that reaches maxRows after an earlier page', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ i: 1 }, { i: 2 }],
          nextToken: 't',
          rowCount: 2,
        })
        .mockResolvedValueOnce({
          rows: [{ i: 3 }, { i: 4 }],
          rowCount: 2,
        });

      const onPage = jest.fn();
      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 3, onPage });
      const result = await collector.collect(queryExecutionId);

      expect(result.truncated).toBe(true);
      expect(result.rows.map((r: ParsedRow) => r.i)).toEqual([1, 2, 3]);
      expect(onPage).toHaveBeenCalledTimes(2);
      expect(onPage).toHaveBeenNthCalledWith(
        1,
        expect.objectContaining({ rows: [{ i: 1 }, { i: 2 }], nextToken: 't' }),
        2,
        CollectionTruncation.NotTruncated,
      );
      expect(onPage).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ rows: [{ i: 3 }], rowCount: 1 }),
        3,
        CollectionTruncation.Truncated,
      );
    });
  });

  describe('stream', () => {
    it('should yield rows one by one', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ id: 1 }, { id: 2 }],
          nextToken: 't',
          rowCount: 2,
        })
        .mockResolvedValueOnce({
          rows: [{ id: 3 }],
          rowCount: 1,
        });

      const collector = new AthenaQueryResultCollector(mockClient);
      const out: ParsedRow[] = [];
      for await (const row of collector.stream(queryExecutionId, (r) => r)) {
        out.push(row);
      }
      expect(out).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }]);
    });

    it('should return completion metadata when stream finishes', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ id: 1 }, { id: 2 }],
          nextToken: 't',
          rowCount: 2,
        })
        .mockResolvedValueOnce({
          rows: [{ id: 3 }],
          rowCount: 1,
        });

      const collector = new AthenaQueryResultCollector(mockClient);
      const read = await readStream(collector.stream(queryExecutionId, (r) => r));

      expect(read.rows).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }]);
      expect(read.completion).toEqual({ totalRows: 3, pageCount: 2, truncated: false });
    });

    it('should report a stream that ends exactly at maxRows as not truncated', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ v: 1 }, { v: 2 }],
        rowCount: 2,
      });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2 });
      const read = await readStream(collector.stream(queryExecutionId, (r) => r));

      expect(read.rows).toEqual([{ v: 1 }, { v: 2 }]);
      expect(read.completion).toEqual({ totalRows: 2, pageCount: 1, truncated: false });
    });

    it('should report a stream as truncated when maxRows is met and a continuation token remains', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ v: 1 }, { v: 2 }],
          nextToken: 't',
          rowCount: 2,
        })
        .mockResolvedValueOnce({
          rows: [{ v: 3 }],
          rowCount: 1,
        });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2 });
      const read = await readStream(collector.stream(queryExecutionId, (r) => r));

      expect(read.rows).toEqual([{ v: 1 }, { v: 2 }]);
      expect(read.completion).toEqual({ totalRows: 2, pageCount: 1, truncated: true });
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should count an empty page in stream completion', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [],
          nextToken: 't',
          rowCount: 0,
        })
        .mockResolvedValueOnce({
          rows: [{ v: 1 }],
          rowCount: 1,
        });

      const collector = new AthenaQueryResultCollector(mockClient);
      const read = await readStream(collector.stream(queryExecutionId, (r) => r));

      expect(read.rows).toEqual([{ v: 1 }]);
      expect(read.completion).toEqual({ totalRows: 1, pageCount: 2, truncated: false });
    });

    it('should call reset before stream execution', async () => {
      mockFetchPageWith.mockResolvedValueOnce({ rows: [], rowCount: 0 });
      const collector = new AthenaQueryResultCollector(mockClient);
      const gen = collector.stream(queryExecutionId, (r) => r);
      await gen.next();
      expect(mockForExecution).toHaveBeenCalledWith(queryExecutionId);
    });
  });

  describe('processBatches', () => {
    it('should call batchProcessor with each page rows and pageIndex', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ x: 'a' }],
          nextToken: 't',
          rowCount: 1,
        })
        .mockResolvedValueOnce({
          rows: [{ x: 'b' }, { x: 'c' }],
          rowCount: 2,
        });

      const collector = new AthenaQueryResultCollector(mockClient);
      const batches: { pageIndex: number; rows: ParsedRow[] }[] = [];
      const result = await collector.processBatches(
        queryExecutionId,
        (r) => r,
        (rows, pageIndex) => {
          batches.push({ pageIndex, rows });
        },
      );

      expect(batches).toEqual([
        { pageIndex: 0, rows: [{ x: 'a' }] },
        { pageIndex: 1, rows: [{ x: 'b' }, { x: 'c' }] },
      ]);
      expect(result).toEqual({ totalRows: 3, pageCount: 2, truncated: false });
    });

    it('should call reset before processBatches execution', async () => {
      mockFetchPageWith.mockResolvedValueOnce({ rows: [], rowCount: 0 });
      const collector = new AthenaQueryResultCollector(mockClient);
      await collector.processBatches(queryExecutionId, (r) => r, () => {});
      expect(mockForExecution).toHaveBeenCalledWith(queryExecutionId);
    });

    it('should not fetch any pages when maxRows is 0', async () => {
      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 0 });
      const batchProcessor = jest.fn();

      const result = await collector.processBatches(queryExecutionId, (r) => r, batchProcessor);

      expect(mockSend).toHaveBeenCalledTimes(1);
      expect(mockForExecution).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
      expect(batchProcessor).not.toHaveBeenCalled();
      expect(result).toEqual({ totalRows: 0, pageCount: 0, truncated: true });
    });

    it('should set truncated to false when processBatches ends exactly at maxRows', async () => {
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ a: 1 }, { a: 2 }],
        rowCount: 2,
      });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2 });
      const result = await collector.processBatches(queryExecutionId, (r) => r, () => {});

      expect(result).toEqual({ totalRows: 2, pageCount: 1, truncated: false });
    });
  });

  describe('query execution wait', () => {
    const succeeded = {
      QueryExecution: {
        Status: {
          State: 'SUCCEEDED',
        },
      },
    };

    it('should read GetQueryExecution before fetching pages', async () => {
      const order: string[] = [];
      mockSend.mockImplementation(() => {
        order.push('send');
        return Promise.resolve(succeeded);
      });
      mockFetchPageWith.mockImplementation(() => {
        order.push('fetch');
        return Promise.resolve({ rows: [{ i: 1 }], rowCount: 1 });
      });

      const collector = new AthenaQueryResultCollector(mockClient);
      const result = await collector.collect(queryExecutionId);

      expect(order).toEqual(['send', 'fetch']);
      expect(mockSend.mock.calls[0][0]).toBeInstanceOf(GetQueryExecutionCommand);
      expect(mockSend.mock.calls[0][0].input).toEqual({ QueryExecutionId: queryExecutionId });
      expect(result.rows).toEqual([{ i: 1 }]);
    });

    it('should keep checking QUEUED and RUNNING until the query succeeds', async () => {
      mockSend
        .mockResolvedValueOnce({
          QueryExecution: { Status: { State: 'QUEUED' } },
        })
        .mockResolvedValueOnce({
          QueryExecution: { Status: { State: 'RUNNING' } },
        })
        .mockResolvedValueOnce(succeeded);
      mockFetchPageWith.mockResolvedValueOnce({ rows: [], rowCount: 0 });

      const collector = new AthenaQueryResultCollector(mockClient);
      const started = Date.now();
      await collector.collect(queryExecutionId, { waitIntervalMs: 20, waitTimeoutMs: 1000 });

      expect(Date.now() - started).toBeLessThan(500);
      expect(mockSend).toHaveBeenCalledTimes(3);
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should sleep only the time remaining when the interval is longer than the timeout', async () => {
      mockSend
        .mockResolvedValueOnce({
          QueryExecution: { Status: { State: 'RUNNING' } },
        })
        .mockResolvedValueOnce(succeeded);
      mockFetchPageWith.mockResolvedValueOnce({ rows: [], rowCount: 0 });

      const collector = new AthenaQueryResultCollector(mockClient);
      const started = Date.now();
      await collector.collect(queryExecutionId, { waitIntervalMs: 5000, waitTimeoutMs: 40 });

      expect(Date.now() - started).toBeLessThan(1000);
      expect(mockSend).toHaveBeenCalledTimes(2);
    });

    it.each([
      'collect',
      'stream',
      'processBatches',
    ] as const)('should time out %s after one check when waitTimeoutMs is 0', async (method) => {
      mockSend.mockResolvedValue({
        QueryExecution: { Status: { State: 'RUNNING' } },
      });

      const collector = new AthenaQueryResultCollector(mockClient);
      const start = {
        collect: () => collector.collect(queryExecutionId, { waitTimeoutMs: 0 }),
        stream: () => collector.stream(queryExecutionId, (row) => row, { waitTimeoutMs: 0 }).next(),
        processBatches: () => collector.processBatches(
          queryExecutionId,
          (row) => row,
          () => undefined,
          { waitTimeoutMs: 0 },
        ),
      }[method];

      const error = await start().catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorQueryWaitTimeoutError);
      const timeout = error as AthenaQueryResultCollectorQueryWaitTimeoutError;
      expect(timeout.code).toBe('QUERY_WAIT_TIMEOUT');
      expect(timeout.queryExecutionId).toBe(queryExecutionId);
      expect(timeout.state).toBe('RUNNING');
      expect(timeout.waitTimeoutMs).toBe(0);
      expect(timeout.message).toBe(
        `Query execution ${queryExecutionId} is RUNNING, expected SUCCEEDED within 0 ms.`,
      );
      expect(mockSend).toHaveBeenCalledTimes(1);
      expect(mockForExecution).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should throw a failed-query error and skip page fetches', async () => {
      mockSend.mockResolvedValueOnce({
        QueryExecution: {
          Status: {
            State: 'FAILED',
            StateChangeReason: 'SYNTAX_ERROR',
          },
        },
      });

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorQueryFailedError);
      expect(error).toBeInstanceOf(AthenaQueryResultCollectorError);
      const failed = error as AthenaQueryResultCollectorQueryFailedError;
      expect(failed.code).toBe('QUERY_FAILED');
      expect(failed.queryExecutionId).toBe(queryExecutionId);
      expect(failed.stateChangeReason).toBe('SYNTAX_ERROR');
      expect(failed.message).toBe(
        `Query execution ${queryExecutionId} is FAILED, expected SUCCEEDED. SYNTAX_ERROR`,
      );
      expect(mockForExecution).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should throw a failed-query error without a reason when Athena omits StateChangeReason', async () => {
      mockSend.mockResolvedValueOnce({
        QueryExecution: { Status: { State: 'FAILED' } },
      });

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 0 });
      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorQueryFailedError);
      const failed = error as AthenaQueryResultCollectorQueryFailedError;
      expect(failed.stateChangeReason).toBeUndefined();
      expect(failed.message).toBe(`Query execution ${queryExecutionId} is FAILED, expected SUCCEEDED.`);
      expect(mockForExecution).not.toHaveBeenCalled();
    });

    it('should throw a cancelled-query error and skip page fetches', async () => {
      mockSend.mockResolvedValueOnce({
        QueryExecution: {
          Status: {
            State: 'CANCELLED',
            StateChangeReason: 'User requested cancellation',
          },
        },
      });

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.stream(queryExecutionId, (row) => row).next()
        .catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorQueryCancelledError);
      const cancelled = error as AthenaQueryResultCollectorQueryCancelledError;
      expect(cancelled.code).toBe('QUERY_CANCELLED');
      expect(cancelled.queryExecutionId).toBe(queryExecutionId);
      expect(cancelled.stateChangeReason).toBe('User requested cancellation');
      expect(cancelled.message).toBe(
        `Query execution ${queryExecutionId} is CANCELLED, expected SUCCEEDED. User requested cancellation`,
      );
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it.each([
      {},
      { QueryExecution: {} },
      { QueryExecution: { Status: {} } },
    ])('should reject a missing query state without waiting %#', async (output) => {
      mockSend.mockResolvedValueOnce(output);

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.collect(queryExecutionId, { waitTimeoutMs: 5_000 }).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorUnexpectedQueryStateError);
      const unexpected = error as AthenaQueryResultCollectorUnexpectedQueryStateError;
      expect(unexpected.code).toBe('UNEXPECTED_QUERY_STATE');
      expect(unexpected.state).toBeUndefined();
      expect(unexpected.message).toBe(`Query execution ${queryExecutionId} is undefined, expected SUCCEEDED.`);
      expect(mockSend).toHaveBeenCalledTimes(1);
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should reject an unrecognized query state without waiting', async () => {
      mockSend.mockResolvedValueOnce({
        QueryExecution: { Status: { State: 'PENDING' } },
      });

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.processBatches(
        queryExecutionId,
        (row) => row,
        () => undefined,
      ).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorUnexpectedQueryStateError);
      const unexpected = error as AthenaQueryResultCollectorUnexpectedQueryStateError;
      expect(unexpected.state).toBe('PENDING');
      expect(unexpected.message).toBe(`Query execution ${queryExecutionId} is PENDING, expected SUCCEEDED.`);
      expect(mockSend).toHaveBeenCalledTimes(1);
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it.each([
      [{ waitTimeoutMs: -1 }, 'waitTimeoutMs', 'waitTimeoutMs must be an integer greater than or equal to 0.'],
      [{ waitTimeoutMs: 1.5 }, 'waitTimeoutMs', 'waitTimeoutMs must be an integer greater than or equal to 0.'],
      [{ waitTimeoutMs: Number.NaN }, 'waitTimeoutMs', 'waitTimeoutMs must be an integer greater than or equal to 0.'],
      [{ waitIntervalMs: 0 }, 'waitIntervalMs', 'waitIntervalMs must be an integer greater than or equal to 1.'],
      [{ waitIntervalMs: 1.2 }, 'waitIntervalMs', 'waitIntervalMs must be an integer greater than or equal to 1.'],
      [
        { waitTimeoutMs: -1, waitIntervalMs: 0 },
        'waitTimeoutMs',
        'waitTimeoutMs must be an integer greater than or equal to 0.',
      ],
    ] as const)('should reject invalid wait options %j', async (waitOptions, field, message) => {
      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.collectWith(
        queryExecutionId,
        (row) => row,
        waitOptions,
      ).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorInvalidWaitError);
      const invalid = error as AthenaQueryResultCollectorInvalidWaitError;
      expect(invalid.code).toBe('INVALID_WAIT');
      expect(invalid.field).toBe(field);
      expect(invalid.message).toBe(message);
      expect(mockSend).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should rethrow GetQueryExecution errors unchanged', async () => {
      const sdkError = new Error('Query execution not found');
      sdkError.name = 'InvalidRequestException';
      mockSend.mockRejectedValueOnce(sdkError);

      const collector = new AthenaQueryResultCollector(mockClient);

      await expect(collector.collect(queryExecutionId)).rejects.toBe(sdkError);
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should wrap a non-Error GetQueryExecution rejection', async () => {
      mockSend.mockRejectedValueOnce('athena down');

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toBe('athena down');
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should abort while GetQueryExecution is in flight', async () => {
      const controller = new AbortController();
      mockSend.mockImplementation(() => new Promise(() => undefined));

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });
      const pending = collector.collect(queryExecutionId);
      await Promise.resolve();
      controller.abort();

      await expect(pending).rejects.toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should finish the wait interval when a signal is attached and the query succeeds', async () => {
      const controller = new AbortController();
      mockSend
        .mockResolvedValueOnce({
          QueryExecution: { Status: { State: 'QUEUED' } },
        })
        .mockResolvedValueOnce(succeeded);
      mockFetchPageWith.mockResolvedValueOnce({ rows: [], rowCount: 0 });

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });
      await collector.collect(queryExecutionId, { waitIntervalMs: 10, waitTimeoutMs: 1000 });

      expect(controller.signal.aborted).toBe(false);
      expect(mockSend).toHaveBeenCalledTimes(2);
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should abort during the wait between GetQueryExecution calls', async () => {
      const controller = new AbortController();
      mockSend.mockResolvedValue({
        QueryExecution: { Status: { State: 'RUNNING' } },
      });

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });
      const pending = collector.collect(queryExecutionId, { waitIntervalMs: 50, waitTimeoutMs: 500 });
      setTimeout(() => controller.abort(), 10);

      await expect(pending).rejects.toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });
  });

  describe('page fetch errors', () => {
    it('should rethrow AthenaQueryResultPagerInvalidMaxResultsError from pager without wrapping', async () => {
      const pagerError = new AthenaQueryResultPagerInvalidMaxResultsError(1001);

      mockFetchPageWith.mockRejectedValueOnce(pagerError);

      const collector = new AthenaQueryResultCollector(mockClient);

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBe(pagerError);
      expect(error).toBeInstanceOf(AthenaQueryResultPagerInvalidMaxResultsError);
      expect(error).toBeInstanceOf(AthenaQueryResultPagerError);
      expect(error).not.toBeInstanceOf(AthenaQueryResultCollectorError);
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should wrap string rejections in Error with the same message', async () => {
      mockFetchPageWith.mockRejectedValueOnce('pager unavailable');

      const collector = new AthenaQueryResultCollector(mockClient);

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toBe('pager unavailable');
    });

    it('should wrap plain-object rejections in Error and preserve cause', async () => {
      const rejection = { message: 'validation failed', field: 'maxResults' };

      mockFetchPageWith.mockRejectedValueOnce(rejection);

      const collector = new AthenaQueryResultCollector(mockClient);

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toBe('validation failed');
      expect((error as Error & { cause?: unknown }).cause).toBe(rejection);
    });

    it('should surface transient API errors from the pager without an application-level retry loop', async () => {
      const internalError = Object.assign(new Error('InternalError'), {
        name: 'InternalServerException',
        $metadata: { httpStatusCode: 500 },
      });

      mockFetchPageWith.mockRejectedValue(internalError);

      const collector = new AthenaQueryResultCollector(mockClient);

      await expect(collector.collect(queryExecutionId)).rejects.toThrow('InternalError');
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });
  });

  describe('signal', () => {
    it('should use the default abort message when the signal has no reason', async () => {
      // AbortController.abort() always stores a DOMException reason, so this stand-in is the only way to leave reason unset.
      const signal = {
        aborted: true,
        reason: undefined,
        onabort: null,
        addEventListener: () => undefined,
        removeEventListener: () => undefined,
        dispatchEvent: () => false,
        throwIfAborted: () => undefined,
      } as unknown as AbortSignal;

      const collector = new AthenaQueryResultCollector(mockClient, { signal });
      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect((error as AthenaQueryResultCollectorAbortError).message).toBe('Aborted');
      expect((error as AthenaQueryResultCollectorAbortError).cause).toBeUndefined();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should throw AbortError when signal is already aborted before collect', async () => {
      const controller = new AbortController();
      controller.abort();

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect(error).toBeInstanceOf(AthenaQueryResultCollectorError);
      expect((error as AthenaQueryResultCollectorAbortError).name).toBe('AbortError');
      expect((error as AthenaQueryResultCollectorAbortError).code).toBe('ABORT');
      expect(mockSend).not.toHaveBeenCalled();
      expect(mockFetchPageWith).not.toHaveBeenCalled();
    });

    it('should normalize a rejected page fetch while a signal is attached', async () => {
      const controller = new AbortController();
      mockFetchPageWith.mockRejectedValueOnce(new Error('fetch failed'));

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });

      await expect(collector.collect(queryExecutionId)).rejects.toThrow('fetch failed');
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should abort during in-flight page fetch', async () => {
      const controller = new AbortController();
      let resolveFetch!: (value: PageResult<{ id: number }>) => void;
      const pendingFetch = new Promise<PageResult<{ id: number }>>((resolve) => {
        resolveFetch = resolve;
      });

      let markFetchStarted!: () => void;
      const fetchStarted = new Promise<void>((resolve) => {
        markFetchStarted = resolve;
      });
      mockFetchPageWith.mockImplementationOnce(() => {
        markFetchStarted();
        return pendingFetch;
      });

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });
      const collectPromise = collector.collect(queryExecutionId);

      await fetchStarted;
      controller.abort();

      await expect(collectPromise).rejects.toMatchObject({ name: 'AbortError' });
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);

      resolveFetch({ rows: [{ id: 1 }], rowCount: 1, pageIndex: 0, cumulativeRowCount: 1 });
    });


    it('should abort during stream iteration', async () => {
      const controller = new AbortController();
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ id: 1 }, { id: 2 }, { id: 3 }],
        rowCount: 3,
        pageIndex: 0,
        cumulativeRowCount: 3,
      } as PageResult<{ id: number }>);

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });
      const gen = collector.stream(queryExecutionId, (r) => r);

      expect((await gen.next()).value).toEqual({ id: 1 });
      controller.abort();
      await expect(gen.next()).rejects.toMatchObject({ name: 'AbortError' });
    });

    it('should abort before invoking batchProcessor in processBatches', async () => {
      const controller = new AbortController();
      mockFetchPageWith.mockResolvedValueOnce({
        rows: [{ n: 1 }],
        rowCount: 1,
        pageIndex: 0,
        cumulativeRowCount: 1,
      } as PageResult<{ n: number }>);

      const batchProcessor = jest.fn();
      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });
      controller.abort();

      await expect(
        collector.processBatches(queryExecutionId, (r) => r, batchProcessor),
      ).rejects.toMatchObject({ name: 'AbortError' });
      expect(batchProcessor).not.toHaveBeenCalled();
    });
  });

  describe('concurrency', () => {
    it('should reject overlapping collect operations', async () => {
      let resolveFetch!: (value: PageResult<{ id: number }>) => void;
      const pendingFetch = new Promise<PageResult<{ id: number }>>((resolve) => {
        resolveFetch = resolve;
      });

      mockFetchPageWith.mockReturnValueOnce(pendingFetch);

      const collector = new AthenaQueryResultCollector(mockClient);
      const first = collector.collect(queryExecutionId);
      await Promise.resolve();

      const error = await collector.collect('other-id').catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorConcurrentUseError);
      expect(error).toBeInstanceOf(AthenaQueryResultCollectorError);
      expect((error as AthenaQueryResultCollectorConcurrentUseError).name).toBe('AthenaQueryResultCollectorConcurrentUseError');
      expect((error as AthenaQueryResultCollectorConcurrentUseError).code).toBe('CONCURRENT_USE');

      resolveFetch({ rows: [], rowCount: 0, pageIndex: 0, cumulativeRowCount: 0 });
      await first;
    });

    it('should reject stream while collect is in flight', async () => {
      let resolveFetch!: (value: PageResult<{ id: number }>) => void;
      const pendingFetch = new Promise<PageResult<{ id: number }>>((resolve) => {
        resolveFetch = resolve;
      });

      mockFetchPageWith.mockReturnValueOnce(pendingFetch);

      const collector = new AthenaQueryResultCollector(mockClient);
      const first = collector.collect(queryExecutionId);
      await Promise.resolve();

      const stream = collector.stream('other-id', (row) => row);
      await expect(stream.next()).rejects.toMatchObject({
        name: 'AthenaQueryResultCollectorConcurrentUseError',
      });

      resolveFetch({ rows: [], rowCount: 0, pageIndex: 0, cumulativeRowCount: 0 });
      await first;
    });

    it('should reject processBatches while stream is in flight', async () => {
      mockFetchPageWith.mockResolvedValue({
        rows: [{ id: 1 }],
        nextToken: 'more',
        rowCount: 1,
        pageIndex: 0,
        cumulativeRowCount: 1,
      } as PageResult<{ id: number }>);

      const collector = new AthenaQueryResultCollector(mockClient);
      const stream = collector.stream(queryExecutionId, (row) => row);
      await stream.next();

      await expect(
        collector.processBatches(queryExecutionId, (row) => row, jest.fn()),
      ).rejects.toMatchObject({
        name: 'AthenaQueryResultCollectorConcurrentUseError',
      });

      await stream.return(undefined);
    });

    it('should allow a new operation after the previous one completes', async () => {
      mockFetchPageWith.mockResolvedValue({ rows: [], rowCount: 0 });

      const collector = new AthenaQueryResultCollector(mockClient);
      await collector.collect(queryExecutionId);
      await expect(collector.collect('other-id')).resolves.toBeDefined();
    });

    it('should release the lock when stream iteration ends early', async () => {
      mockFetchPageWith.mockResolvedValue({
        rows: [{ id: 1 }],
        nextToken: 'more',
        rowCount: 1,
        pageIndex: 0,
        cumulativeRowCount: 1,
      } as PageResult<{ id: number }>);

      const collector = new AthenaQueryResultCollector(mockClient);
      const stream = collector.stream(queryExecutionId, (row) => row);
      await stream.next();
      await expect(stream.return(undefined)).resolves.toMatchObject({ done: true, value: undefined });

      mockFetchPageWith.mockResolvedValueOnce({ rows: [], rowCount: 0 });
      await expect(collector.collect('other-id')).resolves.toBeDefined();
    });
  });

  describe('processBatches maxRows edge cases', () => {
    it('should not process another page after maxRows is exactly met', async () => {
      mockFetchPageWith
        .mockResolvedValueOnce({
          rows: [{ a: 1 }, { a: 2 }],
          nextToken: 't1',
          rowCount: 2,
          pageIndex: 0,
          cumulativeRowCount: 2,
        } as PageResult<unknown>)
        .mockResolvedValueOnce({
          rows: [{ a: 3 }],
          nextToken: 't2',
          rowCount: 1,
          pageIndex: 1,
          cumulativeRowCount: 3,
        } as PageResult<unknown>)
        .mockResolvedValueOnce({
          rows: [{ a: 4 }],
          rowCount: 1,
          pageIndex: 2,
          cumulativeRowCount: 4,
        } as PageResult<unknown>);

      const collector = new AthenaQueryResultCollector(mockClient, { maxRows: 2 });
      const batches: unknown[][] = [];
      const result = await collector.processBatches(
        queryExecutionId,
        (r) => r,
        (rows) => { batches.push(rows); },
      );

      expect(batches).toHaveLength(1);
      expect(result).toEqual({ totalRows: 2, pageCount: 1, truncated: true });
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });
  });

  describe('error normalization', () => {
    it('should normalize rejection with Message (capital M) property', async () => {
      mockFetchPageWith.mockRejectedValueOnce({ Message: 'service unavailable' });

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toBe('service unavailable');
    });

    it('should normalize undefined rejection', async () => {
      mockFetchPageWith.mockRejectedValueOnce(undefined);

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toBe('Unknown error');
    });

    it('should JSON-stringify an object with no message property', async () => {
      mockFetchPageWith.mockRejectedValueOnce({ code: 42, detail: 'oops' });

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toContain('42');
      expect((error as Error & { cause?: unknown }).cause).toEqual({ code: 42, detail: 'oops' });
    });

    it('should handle objects that throw on JSON.stringify', async () => {
      const circular: Record<string, unknown> = {};
      circular.self = circular;

      mockFetchPageWith.mockRejectedValueOnce(circular);

      const collector = new AthenaQueryResultCollector(mockClient);
      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toBe('[object Object]');
    });
  });

  describe('abort edge cases', () => {
    it('should wrap AbortError from fetchPageWith as AthenaQueryResultCollectorAbortError', async () => {
      const abortError = new Error('Aborted');
      abortError.name = 'AbortError';

      mockFetchPageWith.mockRejectedValueOnce(abortError);

      const collector = new AthenaQueryResultCollector(mockClient);

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect(error).toBeInstanceOf(AthenaQueryResultCollectorError);
      expect((error as AthenaQueryResultCollectorAbortError).name).toBe('AbortError');
      expect((error as AthenaQueryResultCollectorAbortError).cause).toBe(abortError);
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should wrap DOMException AbortError as AthenaQueryResultCollectorAbortError without losing the original', async () => {
      const abortError = new DOMException('The operation was aborted.', 'AbortError');

      mockFetchPageWith.mockRejectedValueOnce(abortError);

      const collector = new AthenaQueryResultCollector(mockClient);

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect((error as AthenaQueryResultCollectorAbortError).name).toBe('AbortError');
      expect((error as AthenaQueryResultCollectorAbortError).message).toBe('The operation was aborted.');
      expect((error as AthenaQueryResultCollectorAbortError).cause).toBe(abortError);
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should pass through AthenaQueryResultCollectorAbortError from fetchPageWith without wrapping again', async () => {
      const abortError = new AthenaQueryResultCollectorAbortError('already aborted');

      mockFetchPageWith.mockRejectedValueOnce(abortError);

      const collector = new AthenaQueryResultCollector(mockClient);

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);

      expect(error).toBe(abortError);
      expect(mockFetchPageWith).toHaveBeenCalledTimes(1);
    });

    it('should use string reason from AbortSignal in AbortError message', async () => {
      const controller = new AbortController();
      controller.abort('user cancelled');

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);
      expect(error).toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect((error as AthenaQueryResultCollectorAbortError).name).toBe('AbortError');
      expect((error as AthenaQueryResultCollectorAbortError).message).toBe('user cancelled');
    });

    it('should use Error reason from AbortSignal in AbortError message', async () => {
      const controller = new AbortController();
      controller.abort(new Error('timeout exceeded'));

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);
      expect(error).toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect((error as AthenaQueryResultCollectorAbortError).name).toBe('AbortError');
      expect((error as AthenaQueryResultCollectorAbortError).message).toBe('timeout exceeded');
      expect((error as AthenaQueryResultCollectorAbortError).cause).toBeInstanceOf(Error);
    });

    it('should keep a non-string abort reason as cause', async () => {
      const controller = new AbortController();
      const reason = { code: 'CANCELLED' };
      controller.abort(reason);

      const collector = new AthenaQueryResultCollector(mockClient, { signal: controller.signal });

      const error = await collector.collect(queryExecutionId).catch((caught: unknown) => caught);
      expect(error).toBeInstanceOf(AthenaQueryResultCollectorAbortError);
      expect((error as AthenaQueryResultCollectorAbortError).message).toBe('Aborted');
      expect((error as AthenaQueryResultCollectorAbortError).cause).toEqual(reason);
    });

    it('should reject immediately in raceWithAbort when signal is already aborted', async () => {
      const controller = new AbortController();

      mockFetchPageWith.mockImplementation(() => {
        controller.abort();
        return new Promise<PageResult<unknown>>((resolve) => {
          setTimeout(() => resolve({
            rows: [{ id: 1 }],
            rowCount: 1,
            pageIndex: 0,
            cumulativeRowCount: 1,
          }), 100);
        });
      });

      const collector = new AthenaQueryResultCollector(mockClient, {
        signal: controller.signal,
      });

      await expect(collector.collect(queryExecutionId)).rejects.toMatchObject({ name: 'AbortError' });
    });


  });
});
