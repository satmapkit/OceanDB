"""Exercise the AlongTrack backend boundary without a PostgreSQL database."""

from collections.abc import Generator
from datetime import datetime, timedelta
from threading import Event

import numpy as np
import psycopg
import pytest

from OceanDB.config import Config
from OceanDB.data_access.along_track import (AlongTrack, Mission,
                                             PostgreSQLAlongTrackBackend)
from OceanDB.data_access.base_query import BaseReadQuery
from OceanDB.ocean_data.dataset import Dataset
from OceanDB.schemas.along_track_schema import (along_track_fields,
                                                along_track_schema)

pytestmark = pytest.mark.unit

FIELDS: list[along_track_fields] = ["track", "date_time", "sla_filtered"]
DATE = datetime(2024, 1, 1, 12)
DATES = [DATE, DATE + timedelta(hours=1), DATE + timedelta(hours=2)]
WINDOW = timedelta(hours=6)
LATITUDES = [10.0, 11.0, 12.0]
LONGITUDES = [20.0, 21.0, 22.0]


class _FakeBackend:
    """Minimal injected backend; calls and result objects are observable."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, object]]] = []
        self.radius_result: Dataset[along_track_fields] = Dataset(
            name="along_track",
            data={
                "track": np.array([7]),
                "date_time": np.array([DATE], dtype=object),
                "sla_filtered": np.array([900]),
            },
            dtypes={"track": int, "date_time": datetime, "sla_filtered": float},
            schema=along_track_schema,
        )
        self.nearest_result: Dataset[along_track_fields] = Dataset(
            name="along_track",
            data={
                "track": np.array([8]),
                "date_time": np.array([DATE], dtype=object),
                "distance": np.array([1_234.5]),
                "sla_filtered": np.array([900]),
            },
            dtypes={
                "track": int,
                "date_time": datetime,
                "distance": float,
                "sla_filtered": float,
            },
            schema=along_track_schema,
        )

    def geographic_point_in_r_dt(
        self,
        fields: list[along_track_fields],
        latitude: float,
        longitude: float,
        date: datetime,
        radius: float = 500_000.0,
        time_window: timedelta = timedelta(days=10),
        missions: list[Mission] | None = None,
    ) -> Dataset[along_track_fields] | None:
        self.calls.append(
            (
                "radius",
                dict(
                    fields=fields,
                    latitude=latitude,
                    longitude=longitude,
                    date=date,
                    radius=radius,
                    time_window=time_window,
                    missions=missions,
                ),
            )
        )
        return self.radius_result

    def geographic_point_in_r_dt_batch(
        self,
        fields: list[along_track_fields],
        latitudes: list[float],
        longitudes: list[float],
        dates: list[datetime],
        radius: float = 500_000.0,
        time_window: timedelta = timedelta(days=10),
        missions: list[Mission] | None = None,
        *,
        n_jobs: int = 1,
        chunk_size: int = 16,
    ) -> Generator[Dataset[along_track_fields] | None, None, None]:
        self.calls.append(
            (
                "radius_batch",
                dict(
                    fields=fields,
                    latitudes=latitudes,
                    longitudes=longitudes,
                    dates=dates,
                    radius=radius,
                    time_window=time_window,
                    missions=missions,
                    n_jobs=n_jobs,
                    chunk_size=chunk_size,
                ),
            )
        )
        results = (self.radius_result, None, self.radius_result)
        for index in range(len(latitudes)):
            yield results[index % len(results)]

    def geographic_point_in_r_dt_stream(
        self,
        fields: list[along_track_fields],
        latitudes: list[float],
        longitudes: list[float],
        dates: list[datetime],
        radius: float = 500_000.0,
        time_window: timedelta = timedelta(days=10),
        missions: list[Mission] | None = None,
        *,
        n_jobs: int = 4,
        chunk_size: int = 16,
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        self.calls.append(
            (
                "radius_stream",
                dict(
                    fields=fields,
                    latitudes=latitudes,
                    longitudes=longitudes,
                    dates=dates,
                    radius=radius,
                    time_window=time_window,
                    missions=missions,
                    n_jobs=n_jobs,
                    chunk_size=chunk_size,
                    cancel_event=cancel_event,
                ),
            )
        )
        results = (self.radius_result, None, self.radius_result)
        for index in reversed(range(len(latitudes))):
            yield index, results[index % len(results)]

    def geographic_nearest_neighbors(
        self,
        fields: list[along_track_fields],
        latitude: float,
        longitude: float,
        date: datetime,
        time_window: timedelta = timedelta(days=10),
        missions: list[Mission] | None = None,
        *,
        n_points: int = 3,
        max_radius: float | None = None,
    ) -> Dataset[along_track_fields] | None:
        self.calls.append(
            (
                "nearest",
                dict(
                    fields=fields,
                    latitude=latitude,
                    longitude=longitude,
                    date=date,
                    time_window=time_window,
                    missions=missions,
                    n_points=n_points,
                    max_radius=max_radius,
                ),
            )
        )
        return self.nearest_result

    def geographic_nearest_neighbors_batch(
        self,
        fields: list[along_track_fields],
        latitudes: list[float],
        longitudes: list[float],
        dates: list[datetime],
        time_window: timedelta = timedelta(days=10),
        missions: list[Mission] | None = None,
        *,
        n_points: int = 3,
        max_radius: float | None = None,
        n_jobs: int = 1,
        chunk_size: int = 16,
    ) -> Generator[Dataset[along_track_fields] | None, None, None]:
        self.calls.append(
            (
                "nearest_batch",
                dict(
                    fields=fields,
                    latitudes=latitudes,
                    longitudes=longitudes,
                    dates=dates,
                    time_window=time_window,
                    missions=missions,
                    n_points=n_points,
                    max_radius=max_radius,
                    n_jobs=n_jobs,
                    chunk_size=chunk_size,
                ),
            )
        )
        results = (self.nearest_result, None, self.nearest_result)
        for index in range(len(latitudes)):
            yield results[index % len(results)]

    def geographic_nearest_neighbors_stream(
        self,
        fields: list[along_track_fields],
        latitudes: list[float],
        longitudes: list[float],
        dates: list[datetime],
        time_window: timedelta = timedelta(days=10),
        missions: list[Mission] | None = None,
        *,
        n_points: int = 3,
        max_radius: float | None = None,
        n_jobs: int = 4,
        chunk_size: int = 16,
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        self.calls.append(
            (
                "nearest_stream",
                dict(
                    fields=fields,
                    latitudes=latitudes,
                    longitudes=longitudes,
                    dates=dates,
                    time_window=time_window,
                    missions=missions,
                    n_points=n_points,
                    max_radius=max_radius,
                    n_jobs=n_jobs,
                    chunk_size=chunk_size,
                    cancel_event=cancel_event,
                ),
            )
        )
        results = (self.nearest_result, None, self.nearest_result)
        for index in reversed(range(len(latitudes))):
            yield index, results[index % len(results)]


@pytest.fixture
def injected_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[AlongTrack, _FakeBackend]:
    backend = _FakeBackend()

    def fail_postgres_init(
        self: BaseReadQuery, *args: object, **kwargs: object
    ) -> None:
        pytest.fail("An injected backend must not initialize the PostgreSQL reader")

    def fail_connect(*args: object, **kwargs: object) -> None:
        pytest.fail("An injected backend must not connect to PostgreSQL")

    monkeypatch.setattr(BaseReadQuery, "__init__", fail_postgres_init)
    monkeypatch.setattr(psycopg, "connect", fail_connect)
    return AlongTrack(backend=backend), backend


def test_default_backend_still_constructs_postgres_reader() -> None:
    config = Config(postgres_host="unused.example")
    query = AlongTrack(config=config)
    assert isinstance(query.backend, PostgreSQLAlongTrackBackend)
    assert query.postgresql_backend is query.backend
    assert query.backend.config is config
    assert query.backend.connection_string == config.postgres_dsn


def test_backend_owns_its_configuration() -> None:
    with pytest.raises(ValueError, match="config is only used"):
        AlongTrack(config=Config(), backend=_FakeBackend())


def test_injected_backend_forwards_scalar_queries_and_returns_the_same_datasets(
    injected_backend: tuple[AlongTrack, _FakeBackend],
) -> None:
    query, backend = injected_backend
    missions: list[Mission] = ["j2"]

    assert (
        query.geographic_point_in_r_dt(
            FIELDS, 10.0, 20.0, DATE, 12_000.0, WINDOW, missions
        )
        is backend.radius_result
    )
    assert (
        query.geographic_nearest_neighbors(
            FIELDS, 11.0, 21.0, DATE, WINDOW, missions, max_radius=50_000.0
        )
        is backend.nearest_result
    )
    assert backend.nearest_result.row_count == 1
    assert set(backend.radius_result) == set(FIELDS)
    assert set(backend.nearest_result) == {*FIELDS, "distance"}
    assert backend.nearest_result.name == "along_track"
    assert backend.nearest_result["distance"][0] == 1_234.5
    assert backend.nearest_result.get_unscaled("sla_filtered")[0] == 900
    assert backend.nearest_result["sla_filtered"][0] == pytest.approx(0.9)
    assert backend.calls == [
        (
            "radius",
            dict(
                fields=FIELDS,
                latitude=10.0,
                longitude=20.0,
                date=DATE,
                radius=12_000.0,
                time_window=WINDOW,
                missions=missions,
            ),
        ),
        (
            "nearest",
            dict(
                fields=FIELDS,
                latitude=11.0,
                longitude=21.0,
                date=DATE,
                time_window=WINDOW,
                missions=missions,
                n_points=3,
                max_radius=50_000.0,
            ),
        ),
    ]


@pytest.mark.parametrize(
    "method_name",
    [
        "geographic_point_in_r_dt_batch",
        "geographic_nearest_neighbors_batch",
        "geographic_point_in_r_dt_stream",
        "geographic_nearest_neighbors_stream",
    ],
)
@pytest.mark.parametrize("longitudes, dates", [([], [DATE]), ([20.0], [])])
def test_injected_backend_validates_center_lengths_and_preserves_empty_inputs(
    injected_backend: tuple[AlongTrack, _FakeBackend],
    method_name: str,
    longitudes: list[float],
    dates: list[datetime],
) -> None:
    query, backend = injected_backend
    method = getattr(query, method_name)
    assert list(method(FIELDS, [], [], [])) == []
    backend.calls.clear()
    with pytest.raises(ValueError, match="equal lengths"):
        list(method(FIELDS, [10.0], longitudes, dates))
    assert backend.calls == []


@pytest.mark.parametrize(
    "method_name",
    [
        "geographic_point_in_r_dt_batch",
        "geographic_nearest_neighbors_batch",
        "geographic_point_in_r_dt_stream",
        "geographic_nearest_neighbors_stream",
    ],
)
@pytest.mark.parametrize(
    "options, message",
    [
        ({"n_jobs": 0}, "n_jobs must be at least 1"),
        ({"chunk_size": 0}, "chunk_size must be at least 1"),
    ],
)
def test_injected_backend_rejects_invalid_batch_limits(
    injected_backend: tuple[AlongTrack, _FakeBackend],
    method_name: str,
    options: dict[str, int],
    message: str,
) -> None:
    query, backend = injected_backend
    with pytest.raises(ValueError, match=message):
        list(getattr(query, method_name)(FIELDS, [], [], [], **options))
    assert backend.calls == []


@pytest.mark.parametrize("radius", [-1.0, float("nan"), float("inf")])
def test_injected_backend_rejects_invalid_nearest_radius(
    injected_backend: tuple[AlongTrack, _FakeBackend], radius: float
) -> None:
    query, backend = injected_backend
    with pytest.raises(ValueError, match="max_radius must be finite"):
        query.geographic_nearest_neighbors(FIELDS, 10.0, 20.0, DATE, max_radius=radius)
    with pytest.raises(ValueError, match="max_radius must be finite"):
        list(
            query.geographic_nearest_neighbors_batch(
                FIELDS, LATITUDES, LONGITUDES, DATES, max_radius=radius
            )
        )
    with pytest.raises(ValueError, match="max_radius must be finite"):
        list(
            query.geographic_nearest_neighbors_stream(
                FIELDS, LATITUDES, LONGITUDES, DATES, max_radius=radius
            )
        )
    assert backend.calls == []


@pytest.mark.parametrize(
    "method_name",
    [
        "geographic_point_in_r_dt",
        "geographic_point_in_r_dt_batch",
        "geographic_point_in_r_dt_stream",
    ],
)
@pytest.mark.parametrize("radius", [-1.0, float("nan"), float("inf")])
def test_facade_guards_radius_before_backend_dispatch(
    injected_backend: tuple[AlongTrack, _FakeBackend],
    method_name: str,
    radius: float,
) -> None:
    query, backend = injected_backend
    with pytest.raises(ValueError, match="radius must be finite"):
        if method_name.endswith(("_batch", "_stream")):
            getattr(query, method_name)(FIELDS, [], [], [], radius=radius)
        else:
            getattr(query, method_name)(FIELDS, 10.0, 20.0, DATE, radius=radius)
    assert backend.calls == []


@pytest.mark.parametrize(
    "method_name",
    [
        "geographic_point_in_r_dt",
        "geographic_nearest_neighbors",
        "geographic_point_in_r_dt_batch",
        "geographic_nearest_neighbors_batch",
        "geographic_point_in_r_dt_stream",
        "geographic_nearest_neighbors_stream",
    ],
)
def test_facade_guards_time_window_before_backend_dispatch(
    injected_backend: tuple[AlongTrack, _FakeBackend], method_name: str
) -> None:
    query, backend = injected_backend
    with pytest.raises(ValueError, match="time_window must be nonnegative"):
        if method_name.endswith(("_batch", "_stream")):
            getattr(query, method_name)(FIELDS, [], [], [], time_window=-WINDOW)
        else:
            getattr(query, method_name)(FIELDS, 10.0, 20.0, DATE, time_window=-WINDOW)
    assert backend.calls == []


def test_injected_backend_preserves_scalar_defaults(
    injected_backend: tuple[AlongTrack, _FakeBackend],
) -> None:
    query, backend = injected_backend
    assert (
        query.geographic_point_in_r_dt(FIELDS, 10.0, 20.0, DATE)
        is backend.radius_result
    )
    assert (
        query.geographic_nearest_neighbors(FIELDS, 10.0, 20.0, DATE)
        is backend.nearest_result
    )
    assert backend.calls == [
        (
            "radius",
            dict(
                fields=FIELDS,
                latitude=10.0,
                longitude=20.0,
                date=DATE,
                radius=500_000.0,
                time_window=timedelta(days=10),
                missions=None,
            ),
        ),
        (
            "nearest",
            dict(
                fields=FIELDS,
                latitude=10.0,
                longitude=20.0,
                date=DATE,
                time_window=timedelta(days=10),
                missions=None,
                n_points=3,
                max_radius=None,
            ),
        ),
    ]


@pytest.mark.parametrize(
    "method_name",
    [
        "geographic_point_in_r_dt",
        "geographic_nearest_neighbors",
        "geographic_point_in_r_dt_batch",
        "geographic_nearest_neighbors_batch",
        "geographic_point_in_r_dt_stream",
        "geographic_nearest_neighbors_stream",
    ],
)
def test_facade_guards_fields_before_backend_dispatch(
    injected_backend: tuple[AlongTrack, _FakeBackend],
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
) -> None:
    query, backend = injected_backend
    monkeypatch.delitem(along_track_schema, "track")
    with pytest.raises(ValueError, match="Unknown AlongTrack fields"):
        if method_name.endswith(("_batch", "_stream")):
            getattr(query, method_name)(FIELDS, [], [], [])
        else:
            getattr(query, method_name)(FIELDS, 10.0, 20.0, DATE)
    assert backend.calls == []


@pytest.mark.parametrize(
    "method_name",
    [
        "geographic_point_in_r_dt_batch",
        "geographic_nearest_neighbors_batch",
        "geographic_point_in_r_dt_stream",
        "geographic_nearest_neighbors_stream",
    ],
)
def test_facade_captures_fields_before_iteration(
    injected_backend: tuple[AlongTrack, _FakeBackend], method_name: str
) -> None:
    query, backend = injected_backend
    fields = FIELDS.copy()
    results = getattr(query, method_name)(fields, LATITUDES, LONGITUDES, DATES)
    fields.append("distance")
    list(results)
    assert backend.calls[0][1]["fields"] == FIELDS


def test_injected_backend_forwards_batches_in_input_order(
    injected_backend: tuple[AlongTrack, _FakeBackend],
) -> None:
    query, backend = injected_backend
    missions: list[Mission] = ["j2"]

    radius = list(
        query.geographic_point_in_r_dt_batch(
            FIELDS,
            LATITUDES,
            LONGITUDES,
            DATES,
            12_000.0,
            WINDOW,
            missions,
            n_jobs=1,
            chunk_size=1,
        )
    )
    nearest = list(
        query.geographic_nearest_neighbors_batch(
            FIELDS,
            LATITUDES,
            LONGITUDES,
            DATES,
            WINDOW,
            missions,
            max_radius=50_000.0,
            n_jobs=1,
            chunk_size=1,
        )
    )
    assert radius[0] is backend.radius_result and radius[1] is None
    assert radius[2] is backend.radius_result
    assert nearest[0] is backend.nearest_result and nearest[1] is None
    assert nearest[2] is backend.nearest_result
    assert backend.calls == [
        (
            "radius_batch",
            dict(
                fields=FIELDS,
                latitudes=LATITUDES,
                longitudes=LONGITUDES,
                dates=DATES,
                radius=12_000.0,
                time_window=WINDOW,
                missions=missions,
                n_jobs=1,
                chunk_size=1,
            ),
        ),
        (
            "nearest_batch",
            dict(
                fields=FIELDS,
                latitudes=LATITUDES,
                longitudes=LONGITUDES,
                dates=DATES,
                time_window=WINDOW,
                missions=missions,
                n_points=3,
                max_radius=50_000.0,
                n_jobs=1,
                chunk_size=1,
            ),
        ),
    ]


def test_injected_backend_preserves_batch_defaults(
    injected_backend: tuple[AlongTrack, _FakeBackend],
) -> None:
    query, backend = injected_backend
    assert (
        len(
            list(
                query.geographic_point_in_r_dt_batch(
                    FIELDS, LATITUDES, LONGITUDES, DATES
                )
            )
        )
        == 3
    )
    assert (
        len(
            list(
                query.geographic_nearest_neighbors_batch(
                    FIELDS, LATITUDES, LONGITUDES, DATES
                )
            )
        )
        == 3
    )
    assert backend.calls == [
        (
            "radius_batch",
            dict(
                fields=FIELDS,
                latitudes=LATITUDES,
                longitudes=LONGITUDES,
                dates=DATES,
                radius=500_000.0,
                time_window=timedelta(days=10),
                missions=None,
                n_jobs=1,
                chunk_size=16,
            ),
        ),
        (
            "nearest_batch",
            dict(
                fields=FIELDS,
                latitudes=LATITUDES,
                longitudes=LONGITUDES,
                dates=DATES,
                time_window=timedelta(days=10),
                missions=None,
                n_points=3,
                max_radius=None,
                n_jobs=1,
                chunk_size=16,
            ),
        ),
    ]


@pytest.mark.parametrize("nearest", [False, True], ids=["radius", "nearest"])
@pytest.mark.parametrize("defaults", [False, True], ids=["explicit", "defaults"])
def test_injected_backend_forwards_streams_without_reordering(
    injected_backend: tuple[AlongTrack, _FakeBackend],
    nearest: bool,
    defaults: bool,
) -> None:
    """Forward stream arguments and preserve indices, missing data, and identity."""
    query, backend = injected_backend
    expected: dict[str, object] = dict(
        fields=FIELDS,
        latitudes=LATITUDES,
        longitudes=LONGITUDES,
        dates=DATES,
        cancel_event=None,
    )
    if nearest:
        expected["n_points"] = 3
    if defaults:
        expected.update(
            time_window=timedelta(days=10), missions=None, n_jobs=4, chunk_size=16
        )
        if nearest:
            stream = query.geographic_nearest_neighbors_stream(
                FIELDS, LATITUDES, LONGITUDES, DATES
            )
            expected["max_radius"] = None
        else:
            stream = query.geographic_point_in_r_dt_stream(
                FIELDS, LATITUDES, LONGITUDES, DATES
            )
            expected["radius"] = 500_000.0
    else:
        missions: list[Mission] = ["j2"]
        expected.update(time_window=WINDOW, missions=missions, n_jobs=2, chunk_size=3)
        if nearest:
            stream = query.geographic_nearest_neighbors_stream(
                FIELDS,
                LATITUDES,
                LONGITUDES,
                DATES,
                WINDOW,
                missions,
                max_radius=50_000.0,
                n_jobs=2,
                chunk_size=3,
            )
            expected["max_radius"] = 50_000.0
        else:
            stream = query.geographic_point_in_r_dt_stream(
                FIELDS,
                LATITUDES,
                LONGITUDES,
                DATES,
                12_000.0,
                WINDOW,
                missions,
                n_jobs=2,
                chunk_size=3,
            )
            expected["radius"] = 12_000.0
    results = list(stream)
    assert [index for index, _ in results] == [2, 1, 0]
    dataset = backend.nearest_result if nearest else backend.radius_result
    for index, result in results:
        assert result is (None if index == 1 else dataset)
    assert backend.calls == [
        ("nearest_stream" if nearest else "radius_stream", expected)
    ]


@pytest.mark.parametrize(
    "method_name",
    ["geographic_point_in_r_dt_stream", "geographic_nearest_neighbors_stream"],
)
@pytest.mark.parametrize("missing", [False, True], ids=["noncallable", "missing"])
def test_injected_backend_requires_callable_streams(
    monkeypatch: pytest.MonkeyPatch, method_name: str, missing: bool
) -> None:
    """Reject incomplete backends while preserving configuration-error precedence."""
    if missing:
        monkeypatch.delattr(_FakeBackend, method_name)
    else:
        monkeypatch.setattr(_FakeBackend, method_name, None)
    backend = _FakeBackend()
    with pytest.raises(TypeError, match=method_name):
        AlongTrack(backend=backend)
    with pytest.raises(ValueError, match="config is only used"):
        AlongTrack(config=Config(), backend=backend)


@pytest.mark.parametrize(
    "method_name",
    ["geographic_point_in_r_dt_batch", "geographic_nearest_neighbors_batch"],
)
def test_injected_backend_owns_parallel_batch_capabilities(
    injected_backend: tuple[AlongTrack, _FakeBackend],
    method_name: str,
) -> None:
    query, backend = injected_backend
    method = getattr(query, method_name)
    assert len(list(method(FIELDS, LATITUDES, LONGITUDES, DATES, n_jobs=2))) == 3
    assert backend.calls[0][1]["n_jobs"] == 2


def test_injected_backend_rejects_postgres_sql_observation(
    injected_backend: tuple[AlongTrack, _FakeBackend],
) -> None:
    query, backend = injected_backend
    with pytest.raises(NotImplementedError, match="SQL observation"):
        query.start_debug(lambda query, params, rendered: None)
    with pytest.raises(NotImplementedError, match="SQL observation"):
        query.stop_debug()
    with pytest.raises(NotImplementedError, match="PostgreSQL database access"):
        query.postgresql_backend
    assert backend.calls == []
