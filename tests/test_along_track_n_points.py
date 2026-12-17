"""Nearest-neighbor count validation and delegation."""

from datetime import datetime
from pathlib import Path
from shutil import copyfile
from typing import Literal, TypedDict
from unittest.mock import Mock

import pytest

from OceanDB.config import Config
from OceanDB.data_access.along_track import (AlongTrack, AlongTrackBackend,
                                             PostgreSQLAlongTrackBackend)
from OceanDB.data_access.indexed_along_track import IndexedAlongTrackBackend
from tests.data.along_track_reference.generate import SOURCE_NAME

pytestmark = pytest.mark.unit

Shape = Literal["scalar", "batch", "stream"]
SHAPES: tuple[Shape, ...] = ("scalar", "batch", "stream")
DATE = datetime(2020, 1, 1)


class CountArgument(TypedDict, total=False):
    n_points: int


def _query(
    backend: AlongTrack | AlongTrackBackend,
    shape: Shape,
    n_points: int = 3,
    *,
    empty: bool = False,
    omit_count: bool = False,
) -> object:
    """Call and consume one nearest-query shape.

    :param backend: Public facade or direct backend.
    :param shape: Scalar, ordered-batch, or streaming query.
    :param n_points: Explicit count.
    :param empty: Supply empty center lists for batch and stream queries.
    :param omit_count: Exercise the public default by omitting the keyword.
    :returns: Scalar result or fully consumed generator results.
    """
    kwargs: CountArgument = {} if omit_count else {"n_points": n_points}
    if shape == "scalar":
        return backend.geographic_nearest_neighbors(
            ["latitude"], 0.0, 0.0, DATE, **kwargs
        )
    latitudes = [] if empty else [0.0]
    longitudes = [] if empty else [0.0]
    dates = [] if empty else [DATE]
    if shape == "batch":
        return list(
            backend.geographic_nearest_neighbors_batch(
                ["latitude"], latitudes, longitudes, dates, **kwargs
            )
        )
    return list(
        backend.geographic_nearest_neighbors_stream(
            ["latitude"], latitudes, longitudes, dates, **kwargs
        )
    )


@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("n_points", [None, 3, 1, 5])
def test_facade_forwards_count_and_defaults_to_three(
    monkeypatch: pytest.MonkeyPatch, shape: Shape, n_points: int | None
) -> None:
    """Forward the requested count without restricting backend capabilities.

    :param monkeypatch: Replace direct backend methods with resource-free stubs.
    :param shape: Query shape under test.
    :param n_points: Explicit count, or omitted keyword.
    """
    backend = object.__new__(PostgreSQLAlongTrackBackend)
    scalar = Mock(return_value=None)
    batch = Mock(return_value=iter([None]))
    stream = Mock(return_value=iter([(0, None)]))
    monkeypatch.setattr(backend, "geographic_nearest_neighbors", scalar)
    monkeypatch.setattr(backend, "geographic_nearest_neighbors_batch", batch)
    monkeypatch.setattr(backend, "geographic_nearest_neighbors_stream", stream)

    result = _query(
        AlongTrack(backend=backend),
        shape,
        3 if n_points is None else n_points,
        omit_count=n_points is None,
    )

    expected = {"scalar": None, "batch": [None], "stream": [(0, None)]}
    assert result == expected[shape]
    selected = {"scalar": scalar, "batch": batch, "stream": stream}[shape]
    assert selected.call_count == 1
    assert selected.call_args.kwargs["n_points"] == (
        3 if n_points is None else n_points
    )
    assert sum(stub.call_count for stub in (scalar, batch, stream)) == 1


@pytest.mark.parametrize("shape", ["batch", "stream"])
@pytest.mark.parametrize("n_points", [1, 5])
def test_postgresql_empty_queries_accept_count(shape: Shape, n_points: int) -> None:
    """Accept supported counts without initializing database resources.

    :param shape: Batch or streaming query shape.
    :param n_points: Requested positive neighbor count.
    """
    backend = object.__new__(PostgreSQLAlongTrackBackend)
    assert _query(backend, shape, n_points, empty=True) == []


@pytest.mark.parametrize(
    "shape,empty",
    [
        ("scalar", False),
        ("batch", False),
        ("batch", True),
        ("stream", False),
        ("stream", True),
    ],
)
@pytest.mark.parametrize("n_points", [0, -1, True, False, 3.0, 1.5, "3", None])
def test_facade_rejects_invalid_count_before_backend(
    monkeypatch: pytest.MonkeyPatch, shape: Shape, empty: bool, n_points: int
) -> None:
    """Reject malformed counts even when no centers need querying.

    :param monkeypatch: Install backend calls that must never be reached.
    :param shape: Query shape under test.
    :param empty: Whether center lists are empty.
    :param n_points: Runtime-invalid value supplied by parametrization.
    """
    backend = object.__new__(PostgreSQLAlongTrackBackend)
    forbidden = Mock(side_effect=AssertionError("backend must not be called"))
    for method in (
        "geographic_nearest_neighbors",
        "geographic_nearest_neighbors_batch",
        "geographic_nearest_neighbors_stream",
    ):
        monkeypatch.setattr(backend, method, forbidden)
    facade = AlongTrack(backend=backend)

    with pytest.raises(ValueError, match="^n_points must be a positive integer$"):
        _query(facade, shape, n_points, empty=empty)
    forbidden.assert_not_called()


@pytest.mark.parametrize("shape", ["batch", "stream"])
@pytest.mark.parametrize("n_points", [1, 3, 5, 20])
def test_indexed_empty_queries_accept_count(
    tmp_path: Path,
    shape: Shape,
    n_points: int,
) -> None:
    """Accept positive counts on an initialized indexed backend with no centers.

    :param tmp_path: Isolated source and cache directory parent.
    :param shape: Batch or streaming query shape.
    :param n_points: Requested positive neighbor count.
    """
    product = tmp_path / "product"
    product.mkdir()
    copyfile(
        Path(__file__).parent / "data" / "along_track_reference" / SOURCE_NAME,
        product / SOURCE_NAME,
    )
    backend = IndexedAlongTrackBackend(
        Config.model_construct(
            along_track_data_directory=str(product),
            along_track_cache_directory=str(tmp_path / "cache"),
        )
    )
    assert _query(backend, shape, n_points, empty=True) == []
