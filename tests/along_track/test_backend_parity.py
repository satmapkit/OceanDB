"""Compare PostgreSQL and indexed queries over the shared along-track sources."""

from datetime import datetime, timedelta

import numpy as np
import pytest

from OceanDB.data_access.along_track import AlongTrack
from OceanDB.data_access.indexed_along_track import IndexedAlongTrackBackend
from OceanDB.etl import AlongTrackETL
from OceanDB.ocean_data.dataset import Dataset
from OceanDB.schemas.along_track_schema import (along_track_fields,
                                                along_track_schema)
from tests.database.fixtures import config as config
from tests.database.fixtures import \
    db_with_alongtrack_data as db_with_alongtrack_data
from tests.database.fixtures import db_with_basin_data as db_with_basin_data
from tests.database.fixtures import db_with_db as db_with_db
from tests.database.fixtures import db_with_tables as db_with_tables
from tests.database.fixtures import fresh_db as fresh_db

pytestmark = pytest.mark.uses_database

FIELDS = list(along_track_schema)
DATE = datetime(2013, 1, 5)
WINDOW = timedelta(days=10)


def _assert_parity(
    postgres: Dataset[along_track_fields] | None,
    indexed: Dataset[along_track_fields] | None,
    *,
    nearest: bool,
    case: str,
) -> None:
    """Compare complete rows, allowing tolerance only for WGS84 distances.

    :param postgres: PostgreSQL result, or ``None`` for a missing result.
    :param indexed: Indexed result for the same query.
    :param nearest: Preserve nearest order instead of aligning radius rows.
    :param case: Query description included in assertion failures.
    """
    assert (postgres is None) is (indexed is None), case
    if postgres is None or indexed is None:
        return

    assert postgres.name == indexed.name == "along_track", case
    assert set(postgres) == set(indexed) == set(FIELDS), case
    assert postgres.row_count == indexed.row_count > 0, case
    orders = [
        (
            np.arange(result.row_count)
            if nearest
            else np.lexsort(
                (result["longitude"], result["latitude"], result["date_time"])
            )
        )
        for result in (postgres, indexed)
    ]
    if nearest:
        for result in (postgres, indexed):
            assert np.all(np.diff(result["distance"]) >= 0), case

    for field in FIELDS:
        for left, right in (
            (postgres[field][orders[0]], indexed[field][orders[1]]),
            (
                postgres.get_unscaled(field)[orders[0]],
                indexed.get_unscaled(field)[orders[1]],
            ),
        ):
            message = f"{case}: {field}"
            np.testing.assert_array_equal(
                np.ma.getmaskarray(left), np.ma.getmaskarray(right), err_msg=message
            )
            if field == "distance":
                np.testing.assert_allclose(
                    left, right, rtol=0, atol=1e-4, err_msg=message
                )
            else:
                np.testing.assert_array_equal(left, right, err_msg=message)


@pytest.mark.parametrize(
    "nearest,n_points", [(False, 3), (True, 1), (True, 3), (True, 5)]
)
def test_scalar_backend_parity(
    db_with_alongtrack_data: AlongTrackETL, nearest: bool, n_points: int
) -> None:
    postgres = AlongTrack(config=db_with_alongtrack_data.config)
    indexed = AlongTrack(
        backend=IndexedAlongTrackBackend(db_with_alongtrack_data.config)
    )
    results: dict[str, list[Dataset[along_track_fields]]] = {}

    for case, latitude, longitude, radius in (
        ("ordinary", -39.1, 54.7, 500_000.0),
        ("dateline", -50.0, -179.9, 4_200_000.0),
        ("dateline-equivalent", -50.0, 180.1, 4_200_000.0),
        ("seam", 50.0, 0.1, 4_000_000.0),
        ("seam-equivalent", 50.0, 360.1, 4_000_000.0),
        ("high-latitude", -65.0, 70.0, 500_000.0),
    ):
        results[case] = []
        for label, reader in (("postgres", postgres), ("indexed", indexed)):
            if nearest:
                result = reader.geographic_nearest_neighbors(
                    FIELDS,
                    latitude,
                    longitude,
                    DATE,
                    WINDOW,
                    max_radius=radius,
                    n_points=n_points,
                )
            else:
                result = reader.geographic_point_in_r_dt(
                    FIELDS, latitude, longitude, DATE, radius, WINDOW
                )
            message = f"{case}/{label}"
            assert result is not None, message
            assert result.row_count > 0, message
            if nearest:
                assert result.row_count == n_points, message
            if case in ("dateline", "seam"):
                # Stored longitudes require wrapped membership at these centers.
                assert np.any(np.abs(result["longitude"] - longitude) > 180), message
            results[case].append(result)
        _assert_parity(results[case][0], results[case][1], nearest=nearest, case=case)

    for case in ("dateline", "seam"):
        for label, original, equivalent in zip(
            ("postgres", "indexed"),
            results[case],
            results[f"{case}-equivalent"],
            strict=True,
        ):
            _assert_parity(
                original, equivalent, nearest=nearest, case=f"{case}/{label}/equivalent"
            )


@pytest.mark.parametrize(
    "nearest,n_points", [(False, 3), (True, 1), (True, 3), (True, 5)]
)
def test_exact_observation_backend_parity(
    db_with_alongtrack_data: AlongTrackETL, nearest: bool, n_points: int
) -> None:
    postgres = AlongTrack(config=db_with_alongtrack_data.config)
    indexed = AlongTrack(
        backend=IndexedAlongTrackBackend(db_with_alongtrack_data.config)
    )
    date = datetime(2013, 1, 3, 5, 24, 1, 29837)
    expected: dict[along_track_fields, list[float | str | datetime]] = {
        "file_name": ["required_underscores_j2_20130103.nc"],
        "latitude": [-38.473607],
        "longitude": [54.369872],
        "date_time": [date],
        "distance": [0.0],
        "delta_t": [0.0],
    }
    results: list[Dataset[along_track_fields]] = []
    for label, reader in (("postgres", postgres), ("indexed", indexed)):
        if nearest:
            result = reader.geographic_nearest_neighbors(
                FIELDS,
                -38.473607,
                54.369872,
                date,
                timedelta(0),
                max_radius=0,
                n_points=n_points,
            )
        else:
            result = reader.geographic_point_in_r_dt(
                FIELDS, -38.473607, 54.369872, date, 0, timedelta(0)
            )
        assert result is not None, label
        assert result.row_count == 1, label
        for field, values in expected.items():
            np.testing.assert_array_equal(
                result[field], values, err_msg=f"exact-observation/{label}/{field}"
            )
        results.append(result)
    _assert_parity(results[0], results[1], nearest=nearest, case="exact-observation")


@pytest.mark.parametrize(
    "nearest,n_points", [(False, 3), (True, 1), (True, 3), (True, 5)]
)
def test_batch_backend_parity(
    db_with_alongtrack_data: AlongTrackETL, nearest: bool, n_points: int
) -> None:
    postgres = AlongTrack(config=db_with_alongtrack_data.config)
    indexed = AlongTrack(
        backend=IndexedAlongTrackBackend(db_with_alongtrack_data.config)
    )
    dates = [DATE, datetime(2000, 1, 5), DATE]
    results: list[list[Dataset[along_track_fields] | None]] = []
    for label, reader in (("postgres", postgres), ("indexed", indexed)):
        if nearest:
            batch = reader.geographic_nearest_neighbors_batch(
                FIELDS,
                [-39.1, -39.1, 59.128138],
                [54.7, 54.7, 297.24106],
                dates,
                WINDOW,
                max_radius=500_000,
                n_points=n_points,
                chunk_size=1,
            )
        else:
            batch = reader.geographic_point_in_r_dt_batch(
                FIELDS,
                [-39.1, -39.1, 59.128138],
                [54.7, 54.7, 297.24106],
                dates,
                500_000,
                WINDOW,
                chunk_size=1,
            )
        items = list(batch)
        assert len(items) == 3, label
        assert items[0] is not None and items[0].row_count > 0, label
        assert items[1] is None, label
        assert items[2] is not None and items[2].row_count > 0, label
        assert np.all(items[0]["latitude"] < 0), label
        assert np.all(items[2]["latitude"] > 0), label
        if nearest:
            streamed = dict(
                reader.geographic_nearest_neighbors_stream(
                    FIELDS,
                    [-39.1, -39.1, 59.128138],
                    [54.7, 54.7, 297.24106],
                    dates,
                    WINDOW,
                    max_radius=500_000,
                    n_points=n_points,
                    chunk_size=1,
                )
            )
            assert set(streamed) == {0, 1, 2}, label
            for index, item in enumerate(items):
                _assert_parity(
                    item,
                    streamed[index],
                    nearest=True,
                    case=f"{label}/batch-stream/{index}",
                )
        results.append(items)
    for index, (postgres_item, indexed_item) in enumerate(
        zip(results[0], results[1], strict=True)
    ):
        _assert_parity(
            postgres_item, indexed_item, nearest=nearest, case=f"batch/{index}"
        )
