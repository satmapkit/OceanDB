"""Native indexed streams: science, concurrency, backpressure, and ownership."""

import os
from collections.abc import Generator
from concurrent.futures import CancelledError
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Barrier, Event, Lock, current_thread
from threading import enumerate as enumerate_threads

import numpy as np
import pytest

from OceanDB.config import Config
from OceanDB.data_access.along_track import (AlongTrack, AlongTrackBackend,
                                             Mission)
from OceanDB.data_access.along_track_index import PreparedWindow
from OceanDB.data_access.indexed_along_track import IndexedAlongTrackBackend
from OceanDB.ocean_data.dataset import Dataset
from OceanDB.schemas.along_track_schema import (along_track_fields,
                                                along_track_schema)
from tests.along_track.test_indexed_backend import (DATES, FULL_FIELDS,
                                                    LATITUDE, LONGITUDE,
                                                    NEAREST_FIELDS,
                                                    _assert_source_row)
from tests.along_track.test_indexed_backend import \
    forbid_database_connections as forbid_database_connections
from tests.along_track.test_indexed_backend import \
    source_layout as source_layout

pytestmark = pytest.mark.unit


@pytest.fixture
def backend(
    source_layout: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> IndexedAlongTrackBackend:
    """Construct a direct backend over the synthetic archive.

    :param source_layout: Product root, cache, and literal source file.
    :param monkeypatch: Disable loading the local environment file.
    :returns: Backend without a PostgreSQL facade.
    """
    product, cache, _ = source_layout
    monkeypatch.setitem(Config.model_config, "env_file", None)
    return IndexedAlongTrackBackend(
        Config(
            along_track_data_directory=str(product),
            along_track_cache_directory=str(cache),
        )
    )


def _stream(
    backend: AlongTrackBackend,
    nearest: bool,
    *,
    fields: list[along_track_fields] | None = None,
    latitudes: list[float] | None = None,
    longitudes: list[float] | None = None,
    dates: list[datetime] | None = None,
    radius: float | None = 0.0,
    time_window: timedelta = timedelta(0),
    missions: list[Mission] | None = None,
    n_jobs: int = 4,
    chunk_size: int = 16,
    cancel_event: Event | None = None,
) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
    """Apply lifecycle checks to both public streams.

    :param backend: Direct indexed backend or public facade.
    :param nearest: Use nearest ranking instead of radius membership.
    :param fields: Projection, defaulting to all fields.
    :param latitudes: Paired latitudes, defaulting to the source literals.
    :param longitudes: Paired longitudes, defaulting to the source literals.
    :param dates: Paired dates, defaulting to the source literals.
    :param radius: Spatial radius or optional nearest cap.
    :param time_window: Inclusive temporal half-width.
    :param missions: Literal mission selection.
    :param n_jobs: Query-worker count.
    :param chunk_size: Outstanding centers per worker.
    :param cancel_event: Optional per-stream cancellation signal.
    :returns: Unconsumed native stream.
    """
    fields = FULL_FIELDS if fields is None else fields
    latitudes = list(LATITUDE) if latitudes is None else latitudes
    longitudes = list(LONGITUDE) if longitudes is None else longitudes
    dates = list(DATES) if dates is None else dates
    if nearest:
        return backend.geographic_nearest_neighbors_stream(
            fields,
            latitudes,
            longitudes,
            dates,
            time_window,
            missions,
            max_radius=radius,
            n_jobs=n_jobs,
            chunk_size=chunk_size,
            cancel_event=cancel_event,
        )
    return backend.geographic_point_in_r_dt_stream(
        fields,
        latitudes,
        longitudes,
        dates,
        500_000.0 if radius is None else radius,
        time_window,
        missions,
        n_jobs=n_jobs,
        chunk_size=chunk_size,
        cancel_event=cancel_event,
    )


def _assert_workers_stopped() -> None:
    """Check that a finished or closed stream has joined all its workers."""
    assert not any(
        thread.name.startswith("oceandb-indexed-") for thread in enumerate_threads()
    )


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
@pytest.mark.parametrize("n_jobs", [1, 4], ids=["serial", "threaded"])
@pytest.mark.parametrize("radius", [0.0, 111_000.0, None])
@pytest.mark.parametrize("missions", [None, [], ["j2"], ["j3"]])
def test_stream_matches_serial_science_and_preserves_missing_indices(
    backend: IndexedAlongTrackBackend,
    nearest: bool,
    radius: float | None,
    missions: list[Mission] | None,
    n_jobs: int,
) -> None:
    """Compare every public column, including NaNs and mandatory NN distance.

    :param backend: Synthetic direct backend.
    :param nearest: Query mode.
    :param radius: Radius or nearest cap.
    :param missions: Mission filter, including the distinct empty selection.
    :param n_jobs: Direct serial or native threaded execution.
    """
    indices = [4, 1, 0, 2, 1]
    latitudes = [LATITUDE[index] for index in indices]
    longitudes = [LONGITUDE[index] for index in indices]
    dates = [DATES[index] for index in indices]
    dates[2] += timedelta(days=100)
    fields = NEAREST_FIELDS if nearest else FULL_FIELDS
    window = timedelta(microseconds=4)
    if nearest:
        expected = list(
            backend.geographic_nearest_neighbors_batch(
                fields,
                latitudes,
                longitudes,
                dates,
                window,
                missions,
                max_radius=radius,
            )
        )
    else:
        expected = list(
            backend.geographic_point_in_r_dt_batch(
                fields,
                latitudes,
                longitudes,
                dates,
                500_000.0 if radius is None else radius,
                window,
                missions,
            )
        )
    results = list(
        _stream(
            AlongTrack(backend=backend),
            nearest,
            fields=fields,
            latitudes=latitudes,
            longitudes=longitudes,
            dates=dates,
            radius=radius,
            time_window=window,
            missions=missions,
            n_jobs=n_jobs,
            chunk_size=1,
        )
    )
    assert [index for index, _ in results] == list(range(len(indices)))
    assert dict(results)[2] is None
    for index, actual in results:
        reference = expected[index]
        if reference is None:
            assert actual is None
        else:
            assert isinstance(actual, Dataset)
            assert actual.name == reference.name
            assert actual.row_count == reference.row_count
            assert set(actual) == set(reference)
            for name in reference:
                np.testing.assert_equal(actual[name], reference[name])
                np.testing.assert_equal(
                    actual.get_unscaled(name), reference.get_unscaled(name)
                )
    _assert_workers_stopped()


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_default_four_workers_overlap_and_return_input_order(
    backend: IndexedAlongTrackBackend, monkeypatch: pytest.MonkeyPatch, nearest: bool
) -> None:
    """Later queries finish first without replacing the first center's window."""
    ready = Barrier(4, timeout=10)
    later_finished = Event()
    threads: set[int | None] = set()
    completion_order: list[datetime] = []
    thread_lock = Lock()
    query = backend._query

    def synchronized_query(
        window: PreparedWindow,
        fields: list[along_track_fields],
        latitude: float,
        longitude: float,
        date: datetime,
        radius: float | None,
        *,
        nearest: bool,
        n_points: int = 3,
    ) -> Dataset[along_track_fields] | None:
        with thread_lock:
            threads.add(current_thread().ident)
        ready.wait()
        if date == DATES[0]:
            assert later_finished.wait(10)
        result = query(
            window,
            fields,
            latitude,
            longitude,
            date,
            radius,
            nearest=nearest,
            n_points=n_points,
        )
        with thread_lock:
            completion_order.append(date)
        if date == DATES[3]:
            later_finished.set()
        return result

    monkeypatch.setattr(backend, "_query", synchronized_query)
    if nearest:
        stream = backend.geographic_nearest_neighbors_stream(
            FULL_FIELDS,
            list(LATITUDE[:4]),
            list(LONGITUDE[:4]),
            list(DATES[:4]),
            timedelta(0),
            max_radius=0,
            chunk_size=1,
        )
    else:
        stream = backend.geographic_point_in_r_dt_stream(
            FULL_FIELDS,
            list(LATITUDE[:4]),
            list(LONGITUDE[:4]),
            list(DATES[:4]),
            radius=0,
            time_window=timedelta(0),
            chunk_size=1,
        )
    with closing(stream) as results:
        first = next(results)
        assert first[0] == 0
        assert later_finished.is_set()
        assert len(threads) == 4
        completed = [first, *results]
    assert completion_order[0] != DATES[0]
    assert [index for index, _ in completed] == [0, 1, 2, 3]
    for index, result in completed:
        _assert_source_row(result, index)
    _assert_workers_stopped()


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_early_close_joins_workers_and_allows_backend_reuse(
    backend: IndexedAlongTrackBackend, nearest: bool
) -> None:
    """Closing a partially consumed stream releases workers and ownership."""
    with closing(_stream(backend, nearest, n_jobs=2, chunk_size=1)) as stream:
        next(stream)
    _assert_workers_stopped()
    backend.refresh()
    assert [index for index, _ in _stream(backend, nearest)] == list(range(len(DATES)))
    _assert_workers_stopped()


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_stream_eventually_cancels_and_allows_backend_reuse(
    backend: IndexedAlongTrackBackend, nearest: bool
) -> None:
    """Cancellation eventually raises without prescribing buffered results."""
    cancel_event = Event()
    with closing(
        _stream(backend, nearest, n_jobs=2, chunk_size=1, cancel_event=cancel_event)
    ) as stream:
        next(stream)
        cancel_event.set()
        with pytest.raises(CancelledError):
            list(stream)
    _assert_workers_stopped()
    assert len(list(_stream(backend, nearest))) == len(DATES)
    _assert_workers_stopped()


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
@pytest.mark.parametrize("n_jobs", [1, 4], ids=["serial", "threaded"])
def test_active_stream_rejects_other_operations_and_releases_ownership(
    backend: IndexedAlongTrackBackend, nearest: bool, n_jobs: int
) -> None:
    """Reject overlapping streams and external cache mutation, then allow reuse.

    :param backend: Synthetic direct backend.
    :param nearest: Query mode.
    :param n_jobs: Direct serial or native threaded execution.
    """
    with closing(_stream(backend, nearest, n_jobs=n_jobs, chunk_size=1)) as results:
        next(results)
        with pytest.raises(RuntimeError, match="stream.*active"):
            next(_stream(backend, not nearest))
        with pytest.raises(RuntimeError, match="stream.*active"):
            backend.refresh()
        with pytest.raises(RuntimeError, match="stream.*active"):
            backend.prepare_grid([LATITUDE[0]], [LONGITUDE[0]])
        with pytest.raises(RuntimeError, match="stream.*active"):
            backend.prepare_window(DATES[0], timedelta(0))
        with pytest.raises(RuntimeError, match="stream.*active"):
            backend.geographic_nearest_neighbors(
                ["track"], LATITUDE[0], LONGITUDE[0], DATES[0]
            )
    assert len(list(_stream(backend, nearest))) == len(DATES)
    _assert_workers_stopped()


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_worker_failure_joins_active_workers_and_allows_backend_reuse(
    backend: IndexedAlongTrackBackend,
    monkeypatch: pytest.MonkeyPatch,
    nearest: bool,
) -> None:
    """Preserve a query failure while another worker is active, then clean up."""
    ready = Barrier(2, timeout=10)
    original = ValueError("injected stream failure")
    query = backend._query

    def fail_one_query(
        window: PreparedWindow,
        fields: list[along_track_fields],
        latitude: float,
        longitude: float,
        date: datetime,
        radius: float | None,
        *,
        nearest: bool,
        n_points: int = 3,
    ) -> Dataset[along_track_fields] | None:
        ready.wait()
        if date == DATES[0]:
            raise original
        return query(
            window,
            fields,
            latitude,
            longitude,
            date,
            radius,
            nearest=nearest,
            n_points=n_points,
        )

    with monkeypatch.context() as patch:
        patch.setattr(backend, "_query", fail_one_query)
        with closing(
            _stream(
                backend,
                nearest,
                latitudes=list(LATITUDE[:2]),
                longitudes=list(LONGITUDE[:2]),
                dates=list(DATES[:2]),
                n_jobs=2,
                chunk_size=1,
            )
        ) as stream:
            with pytest.raises(ValueError) as raised:
                list(stream)
        assert raised.value is original
    _assert_workers_stopped()
    assert len(list(_stream(backend, nearest))) == len(DATES)
    _assert_workers_stopped()


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_preparation_failure_releases_ownership(
    backend: IndexedAlongTrackBackend, monkeypatch: pytest.MonkeyPatch, nearest: bool
) -> None:
    """Preparation errors propagate and leave the backend reusable."""

    def fail(*args: object, **kwargs: object) -> None:
        raise ValueError("injected preparation failure")

    with monkeypatch.context() as patch:
        patch.setattr(backend._index, "_prepare_window", fail)
        with pytest.raises(ValueError, match="injected preparation failure"):
            list(_stream(backend, nearest, chunk_size=1))
    _assert_workers_stopped()
    backend.refresh()
    assert len(list(_stream(backend, nearest))) == len(DATES)


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_empty_stream_validates_without_starting_work(
    backend: IndexedAlongTrackBackend, monkeypatch: pytest.MonkeyPatch, nearest: bool
) -> None:
    """Empty inputs must not create workers or prepare source windows.

    :param backend: Synthetic direct backend.
    :param monkeypatch: Scoped work prohibition.
    :param nearest: Query mode.
    """

    query = AlongTrack(backend=backend)

    def fail(*args: object, **kwargs: object) -> None:
        pytest.fail("Empty streams must not start work")

    monkeypatch.setattr(
        "OceanDB.data_access.indexed_along_track.ThreadPoolExecutor", fail
    )
    monkeypatch.setattr(backend._index, "_prepare_window", fail)
    assert list(_stream(query, nearest, latitudes=[], longitudes=[], dates=[])) == []
    with pytest.raises(ValueError, match="equal lengths"):
        next(_stream(query, nearest, latitudes=[], longitudes=[], dates=[DATES[0]]))
    for n_jobs, chunk_size in [(0, 1), (-1, 1), (1, 0), (1, -1)]:
        with pytest.raises(ValueError, match="at least 1"):
            next(
                _stream(
                    query,
                    nearest,
                    latitudes=[],
                    longitudes=[],
                    dates=[],
                    n_jobs=n_jobs,
                    chunk_size=chunk_size,
                )
            )
    for radius in [-1.0, float("nan"), float("inf")]:
        with pytest.raises(ValueError, match="radius must be finite"):
            next(
                _stream(
                    query,
                    nearest,
                    latitudes=[],
                    longitudes=[],
                    dates=[],
                    radius=radius,
                )
            )
    with pytest.raises(ValueError, match="time_window must be nonnegative"):
        next(
            _stream(
                query,
                nearest,
                latitudes=[],
                longitudes=[],
                dates=[],
                time_window=timedelta(days=-1),
            )
        )
    monkeypatch.delitem(along_track_schema, "track")
    with pytest.raises(ValueError, match="Unknown AlongTrack fields"):
        next(
            _stream(
                query,
                nearest,
                fields=["track"],
                latitudes=[],
                longitudes=[],
                dates=[],
            )
        )


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_stream_rejects_timezone_aware_centers(
    backend: IndexedAlongTrackBackend, nearest: bool
) -> None:
    """Preserve indexed UTC-naive time requirements across the thread boundary.

    :param backend: Synthetic direct backend.
    :param nearest: Query mode.
    """
    with pytest.raises(ValueError, match="UTC-naive"):
        list(
            _stream(
                backend,
                nearest,
                latitudes=[LATITUDE[0]],
                longitudes=[LONGITUDE[0]],
                dates=[DATES[0].replace(tzinfo=timezone.utc)],
            )
        )
    _assert_workers_stopped()


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_stream_construction_and_unstarted_close_do_no_work(
    backend: IndexedAlongTrackBackend, monkeypatch: pytest.MonkeyPatch, nearest: bool
) -> None:
    """Constructing a stream must not claim ownership or start preparation.

    :param backend: Synthetic direct backend.
    :param monkeypatch: Scoped work prohibition.
    :param nearest: Query mode.
    """

    def fail(*args: object, **kwargs: object) -> None:
        pytest.fail("An unstarted stream must not create an executor")

    monkeypatch.setattr(
        "OceanDB.data_access.indexed_along_track.ThreadPoolExecutor", fail
    )
    stream = _stream(backend, nearest)
    assert not backend._index._stream_lock.locked()
    stream.close()
    assert backend.stats.window_builds == backend.stats.source_reads == 0
    _assert_workers_stopped()


def test_owner_preparation_releases_ownership_after_exception(
    backend: IndexedAlongTrackBackend,
) -> None:
    """Release exclusive preparation even when its caller raises.

    :param backend: Synthetic direct backend.
    """
    index = backend._index
    window: PreparedWindow | None = None
    with pytest.raises(ValueError, match="injected owner failure"):
        with index.preparation() as prepare_window:
            assert index._stream_lock.locked()
            window = prepare_window(DATES[0], timedelta(0), None)
            assert index._window is window
            with pytest.raises(RuntimeError, match="stream.*active"):
                index.require_idle()
            with pytest.raises(RuntimeError, match="stream.*active"):
                index.prepare_window(DATES[0], timedelta(0))
            raise ValueError("injected owner failure")
    assert not index._stream_lock.locked()
    index.require_idle()
    assert window is not None
    assert index.prepare_window(DATES[0], timedelta(0)) is window


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_stream_preserves_source_change_errors(
    backend: IndexedAlongTrackBackend,
    source_layout: tuple[Path, Path, Path],
    nearest: bool,
) -> None:
    """Changed sources must raise rather than appear as missing observations.

    :param backend: Backend with the original pinned inventory.
    :param source_layout: Product root, cache, and mutable source copy.
    :param nearest: Query mode.
    """
    _, _, source = source_layout
    stat = source.stat()
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns + 2_000_000_000))
    with pytest.raises(RuntimeError, match="source changed"):
        list(_stream(backend, nearest))
    _assert_workers_stopped()
    backend.refresh()
    assert len(list(_stream(backend, nearest))) == len(DATES)


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
def test_workers_share_prepared_arrays_and_preserve_geometry_statistics(
    backend: IndexedAlongTrackBackend, nearest: bool
) -> None:
    """Repeated centers reuse one window and account for every cached lookup.

    :param backend: Synthetic direct backend.
    :param nearest: Query mode.
    """
    backend.prepare_grid([LATITUDE[1]], [LONGITUDE[1]], radius=0)
    results = list(
        _stream(
            backend,
            nearest,
            latitudes=[LATITUDE[1]] * 60,
            longitudes=[LONGITUDE[1]] * 60,
            dates=[DATES[1]] * 60,
        )
    )
    assert len(results) == backend.stats.geometry_hits == 60
    assert backend.stats.source_reads == backend.stats.window_builds == 1
    for _, result in results:
        _assert_source_row(result, 1)
    _assert_workers_stopped()
