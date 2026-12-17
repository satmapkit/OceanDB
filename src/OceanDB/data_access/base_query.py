from __future__ import annotations

from concurrent.futures import CancelledError, ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from queue import Empty, Queue
from threading import Event, Semaphore
from typing import Any, Callable, Generator, Iterable, Mapping

import numpy as np
from psycopg import sql
from psycopg.rows import dict_row

from OceanDB.ocean_data.dataset import Dataset, K
from OceanDB.ocean_data.ocean_data import OceanDataField
from OceanDB.OceanDB import OceanDB
from OceanDB.query_spec import QuerySpec, render_query

QueryObserver = Callable[[sql.Composed, Mapping[str, Any], str], None]


QueryJob = list[list[int]]


@dataclass(frozen=True)
class QueryPlan:
    """Assignment of every input query to exactly one worker chunk."""

    chunks: dict[int, int]  # index -> chunk
    jobs: dict[int, int]  # chunk -> job

    def validate(self, n_queries: int) -> None:
        if not set(self.chunks.keys()) == set(range(n_queries)):
            raise ValueError(
                "Invalid query plan: all indices must be allocated to a chunk"
            )
        if not set(self.chunks.values()) == set(self.jobs.keys()):
            raise ValueError(
                "Invalid query plan: all chunks must be allocated to a job"
            )

    def __len__(self) -> int:
        """Number of jobs in this plan"""
        return len(set(self.jobs.values()))

    def job_chunks(self) -> list[QueryJob]:
        chunks: dict[int, list[int]] = {}
        for index, chunk in self.chunks.items():
            if chunk not in chunks:
                chunks[chunk] = []
            chunks[chunk].append(index)

        jobs: dict[int, list[list[int]]] = {}
        for chunk, job in self.jobs.items():
            if job not in jobs:
                jobs[job] = []
            jobs[job].append(chunks[chunk])

        return list(jobs.values())


class BaseReadQuery(OceanDB):
    """
    Base class for read-only query services.

    Supports:

    * ad-hoc user-supplied queries + schemas via QuerySpec
    * output processed into arbitrary schemas

    The core contract is:

    * SQL aliases == schema keys
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.query_observer: QueryObserver | None = None

    def start_debug(self, query_observer: QueryObserver):
        """
        Enable SQL rendering callbacks for subsequent read queries.

        When active, each executed query is rendered with bound parameters and
        passed to ``query_observer`` before execution. This is intended for
        lightweight debugging/profiling workflows such as capturing SQL for
        ``EXPLAIN ANALYZE``.

        Example:

        .. code-block:: python

            along_track.start_debug(lambda x,y,z: print(z))
            along_track.geographic_nearest_neighbors(...)

        :param query_observer:
            Callback invoked with the fully rendered SQL string.
        """
        self.query_observer = query_observer

    def stop_debug(self):
        """
        Disable SQL rendering callbacks for subsequent read queries.

        After this is called, queries execute normally without rendering SQL for
        observation.
        """
        self.query_observer = None

    def execute_read_query(
        self,
        query_spec: QuerySpec,
        *,
        fields: Iterable[K],
        params: Mapping[str, Any],
        dataset_name: str = "query_result",
    ) -> Dataset[K] | None:
        """
        Execute a single query and return a Dataset, or None if empty.

        :param query_spec:
            The specification for the query to be made

        :param fields:
            Set of fields to be extracted from the query

        :param params:
            Set of parameters to be passed to the query

        :param dataset_name:
            Name to give to the resulting dataset
            (this is mostly used for output to NETCDF)
        """

        sql_query = query_spec.sql_projection_compiler(fields)
        should_render_query = self.query_observer is not None

        with self.cursor(
            row_factory=dict_row, debug=should_render_query, use_geometry=True
        ) as cur:
            if self.query_observer is not None:
                rendered_query = render_query(
                    conn=cur.connection,
                    cursor=cur,
                    query=sql_query,
                    params=params,
                )
                self.query_observer(
                    sql_query,
                    params,
                    rendered_query,
                )

            cur.execute(sql_query, params)
            rows: list[Mapping[str, Any]] = cur.fetchall()

        if not rows:
            return None

        return self._build_dataset(
            schema=query_spec.schema,
            rows=rows,
            dataset_name=dataset_name,
        )

    def execute_batch_read_query(
        self,
        query_spec: QuerySpec,
        *,
        fields: Iterable[K],
        params_batch: Iterable[Mapping[str, Any]],
        dataset_name: str = "query_result",
    ) -> Generator[Dataset[K] | None, None, None]:
        """
        Execute the same query over many different parameters.
        For each result, yield a Dataset, or None if empty.

        :param query_spec:
            The specification for the query to be made

        :param fields:
            Set of fields to be extracted from the query

        :param params:
            Iterable of desired query params, one for each query.

        :param dataset_name:
            Name to give to the resulting dataset
            (this is mostly used for output to NETCDF)
        """

        sql_query = query_spec.sql_projection_compiler(fields)
        params_batch_list = list(params_batch)

        if not params_batch_list:
            return

        with self.cursor(
            row_factory=dict_row,
            debug=self.query_observer is not None,
            use_geometry=True,
        ) as cur:
            if self.query_observer is not None:
                rendered_query = render_query(
                    conn=cur.connection,
                    cursor=cur,
                    query=sql_query,
                    params=params_batch_list[0],
                )
                self.query_observer(
                    sql_query,
                    params_batch_list[0],
                    rendered_query,
                )

            cur.executemany(
                sql_query,
                params_batch_list,
                returning=True,
            )
            while True:
                rows: list[Mapping[str, Any]] = cur.fetchall()

                if not rows:
                    yield None
                else:
                    yield self._build_dataset(
                        schema=query_spec.schema,
                        rows=rows,
                        dataset_name=dataset_name,
                    )

                if not cur.nextset():
                    break

    def execute_batch_read_query_stream(
        self,
        query_spec: QuerySpec[K],
        *,
        fields: Iterable[K],
        params_batch: Iterable[Mapping[str, Any]],
        plan: QueryPlan,
        dataset_name: str = "query_result",
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[K] | None], None, None]:
        """Execute a bounded batch and yield indexed results as they finish.

        One job runs directly, without worker machinery. Parallel jobs reserve
        capacity before executing each chunk and release it when the caller
        resumes a yielded result. At most the number of jobs times the largest
        chunk size centers are executing or buffered.

        :param query_spec: Query projection and schema.
        :param fields: Requested fields.
        :param params_batch: Parameters paired with input indices.
        :param plan: Complete assignment of input indices to chunks and jobs.
        :param dataset_name: Name for returned datasets.
        :param cancel_event: Optional per-stream cooperative cancellation signal.
        :returns: Indexed datasets, or ``None`` for empty matches.
        :raises CancelledError: If cancellation is requested during iteration.

        Close partially consumed generators to cancel pending work and close
        active chunk generators. Running database calls are awaited, not
        forcibly interrupted.
        """
        params = list(params_batch)
        plan.validate(len(params))

        def check_cancelled() -> None:
            if cancel_event is not None and cancel_event.is_set():
                raise CancelledError("OceanDB query stream cancelled")

        check_cancelled()
        if not params:
            return

        selected_fields = tuple(fields)
        jobs = plan.job_chunks()

        def read_chunk(
            chunk: list[int],
        ) -> Generator[tuple[int, Dataset[K] | None], None, None]:
            check_cancelled()
            with closing(
                self.execute_batch_read_query(
                    query_spec=query_spec,
                    fields=selected_fields,
                    params_batch=[params[index] for index in chunk],
                    dataset_name=dataset_name,
                )
            ) as chunk_results:
                for index, result in zip(chunk, chunk_results, strict=True):
                    check_cancelled()
                    yield index, result
            check_cancelled()

        if len(jobs) == 1:
            for chunk in jobs[0]:
                yield from read_chunk(chunk)
            return

        # Credits bound data; terminal notifications must never block shutdown.
        results: Queue[tuple[int, Dataset[K] | None] | BaseException | None] = Queue()
        capacity = Semaphore(
            len(jobs) * max(len(chunk) for job in jobs for chunk in job)
        )
        stopped = Event()

        def run_job(job: QueryJob) -> None:
            try:
                for chunk in job:
                    reserved = 0
                    try:
                        for _ in chunk:
                            while not stopped.is_set():
                                check_cancelled()
                                if capacity.acquire(timeout=0.05):
                                    reserved += 1
                                    break
                            else:
                                return
                        if stopped.is_set():
                            return
                        with closing(read_chunk(chunk)) as chunk_results:
                            for result in chunk_results:
                                if stopped.is_set():
                                    return
                                results.put(result)
                                reserved -= 1
                    finally:
                        for _ in range(reserved):
                            capacity.release()
            except BaseException as error:
                results.put(error)
                stopped.set()
            finally:
                results.put(None)

        executor = ThreadPoolExecutor(
            max_workers=len(jobs), thread_name_prefix="oceandb-postgresql-query"
        )
        cancellation: CancelledError | None = None
        try:
            for job in jobs:
                executor.submit(run_job, job)

            finished = 0
            while finished < len(jobs):
                if cancel_event is not None and cancel_event.is_set():
                    break
                try:
                    result = results.get(timeout=0.05)
                except Empty:
                    continue
                if result is None:
                    finished += 1
                elif isinstance(result, BaseException):
                    raise result
                else:
                    try:
                        if cancel_event is not None and cancel_event.is_set():
                            break
                        yield result
                    finally:
                        capacity.release()
        except CancelledError as error:
            cancellation = error
        finally:
            stopped.set()
            executor.shutdown(wait=True, cancel_futures=True)
        if cancellation is not None or (
            cancel_event is not None and cancel_event.is_set()
        ):
            # Native failures during shutdown take precedence over cancellation.
            while True:
                try:
                    result = results.get_nowait()
                except Empty:
                    break
                if isinstance(result, BaseException) and not isinstance(
                    result, CancelledError
                ):
                    raise result
            if cancellation is not None:
                raise cancellation
            check_cancelled()

    def _build_dataset(
        self,
        *,
        schema: Mapping[K, OceanDataField],
        rows: list[Mapping[str, Any]],
        dataset_name: str = "query_result",
    ) -> Dataset[K]:
        """
        Given a schema and a nonempty list of dict rows, construct a Dataset.

        Notes:
        - Missing keys are skipped.

        :param schema:
            Schema to be used when parsing the input data (rows) into the output dataset

        :param rows:
            Nonempty input data; callers must handle empty results before calling.
            Rows are retrieved with:

            .. code-block:: python

                with self.cursor(row_factory=dict_row) as cur:
                    cur.execute(sql_query, params)
                    rows = cur.fetchall()


        """
        data: dict[K, np.ndarray] = {}
        dtypes: dict[K, type] = {}

        row0 = rows[0]

        for name, field in schema.items():
            if field.export_name not in row0:
                continue

            values = [row[field.export_name] for row in rows]

            arr: np.ndarray[tuple[int, ...], np.dtype[np.generic]]
            if field.python_type is not None:
                arr = np.asarray(values, dtype=field.python_type)
            else:
                arr = np.asarray(values)

            data[name] = arr
            if field.python_type is not None:
                dtypes[name] = field.python_type

        return Dataset(
            name=dataset_name,
            data=data,
            dtypes=dtypes,
            schema=schema,
        )
