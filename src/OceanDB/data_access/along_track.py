from datetime import datetime, timedelta
from functools import cached_property
from math import isfinite
from typing import Any, Generator, Protocol

from OceanDB.along_track_missions import Mission as Mission
from OceanDB.config import Config
from OceanDB.data_access.base_query import (BaseReadQuery, QueryObserver,
                                            QuerySpec)
from OceanDB.data_access.query_plan import _plan_by_basin
from OceanDB.ocean_data.basins import BasinConnections, BasinMask
from OceanDB.ocean_data.dataset import Dataset
from OceanDB.schemas.along_track_schema import (along_track_fields,
                                                along_track_schema)


class AlongTrackBackend(Protocol):
    """Scalar, ordered-batch, and streaming AlongTrack query operations.

    Backends return ordinary OceanDB :class:`Dataset` objects (or ``None``),
    with the selection, projection, and ordering semantics in the AlongTrack
    scientific contract. SQL execution and database ownership are not part of
    this interface.

    Query implementations receive fields validated and captured by ``AlongTrack``
    and a positive integer ``n_points`` for nearest-neighbor operations.
    """

    def geographic_point_in_r_dt(
        self,
        fields: list[along_track_fields],
        latitude: float,
        longitude: float,
        date: datetime,
        radius: float = 500_000.0,
        time_window: timedelta = timedelta(days=10),
        missions: list[Mission] | None = None,
    ) -> Dataset[along_track_fields] | None: ...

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
    ) -> Generator[Dataset[along_track_fields] | None, None, None]: ...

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
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """
        Stream r dt results with their original input indices.

        Streams yield ``(input_index, Dataset | None)`` once per center, in completion
        order. ``None`` means no matching observations; empty input yields nothing.
        Close partially consumed generators to release backend resources.
        """
        ...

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
    ) -> Dataset[along_track_fields] | None: ...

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
    ) -> Generator[Dataset[along_track_fields] | None, None, None]: ...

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
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """
        Stream nearest-neighbor results with their original input indices.

        Streams yield ``(input_index, Dataset | None)`` once per center, in completion
        order. ``None`` means no matching observations; empty input yields nothing.
        Close partially consumed generators to release backend resources.
        """
        ...


class AlongTrackCapabilityError(NotImplementedError):
    """An operation is not available for the selected AlongTrack backend."""


class PostgreSQLAlongTrackBackend(BaseReadQuery):
    # Domain key used by BaseQuery metadata registry
    # ALONG_TRACK_DOMAIN = "along_track"

    _along_track_nearest_neighbor_query = (
        "queries/along_track/geographic_nearest_neighbor.sql"
    )
    _along_track_spatiotemporal_query = (
        "queries/along_track/geographic_points_in_spatialtemporal_window.sql"
    )
    _along_track_nearest_neighbor_without_mission_query = (
        "queries/along_track/geographic_nearest_neighbor_without_mission.sql"
    )
    _along_track_spatiotemporal_without_mission_query = (
        "queries/along_track/"
        "geographic_points_in_spatialtemporal_window_without_mission.sql"
    )

    _projected_spatio_temporal_query_mask = "queries/along_track/geographic_points_in_spatialtemporal_projected_window_nomask.sql"
    _projected_spatio_temporal_query_no_mask = (
        "queries/along_track/geographic_points_in_spatialtemporal_window.sql"
    )

    @cached_property
    def basin_mask_lookup(self) -> BasinMask:
        return BasinMask()

    @cached_property
    def basin_connections(self) -> BasinConnections:
        return BasinConnections()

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
        """
        Return along-track observations within a radius and time window.

        Spatial membership uses WGS84 ellipsoidal distance in meters.
        Observations must also pass the mission and connected-basin filters.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested and uses the same WGS84 metric. Requested ``delta_t`` is
            signed seconds from ``date - date_time`` (center minus observation).
        :param latitude:
            Query-center latitude in degrees.
        :param longitude:
            Query-center longitude in degrees.
        :param date:
            Center of the temporal window.
        :param radius:
            Inclusive spatial radius in meters; defaults to ``500_000.0``.
        :param time_window:
            Temporal half-width; defaults to ten days. Both endpoints of
            ``[date - time_window, date + time_window]`` are included.
        :param missions:
            Canonical mission names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :returns:
            A :class:`Dataset <OceanDB.ocean_data.dataset.Dataset>` containing
            the requested fields, or ``None`` if no observations match.
        """

        return next(
            self.geographic_point_in_r_dt_batch(
                fields=fields,
                latitudes=[latitude],
                longitudes=[longitude],
                dates=[date],
                radius=radius,
                time_window=time_window,
                missions=missions,
            )
        )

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
        """
        Query radius-and-time windows for equally sized lists of centers.

        Each center uses :meth:`geographic_point_in_r_dt` semantics, including
        WGS84 ellipsoidal distances, filtering, and projected-field meanings.

        :param fields:
            Requested along-track fields; ``distance`` remains optional.
        :param latitudes:
            Query-center latitudes in degrees.
        :param longitudes:
            Query-center longitudes in degrees, paired with latitudes by index.
        :param dates:
            Temporal centers, paired with coordinates by index.
        :param radius:
            Inclusive spatial radius in meters; defaults to ``500_000.0``.
        :param time_window:
            Inclusive temporal half-width around each date; defaults to ten days.
        :param missions:
            Canonical mission names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :param n_jobs:
            Number of worker jobs, at least one; defaults to ``1``.
        :param chunk_size:
            Maximum centers per basin-homogeneous chunk, at least one;
            defaults to ``16``.
        :returns:
            A generator yielding one Dataset or ``None`` per center in input
            order. ``None`` means no matching observations; empty input lists
            yield no results.
        :raises ValueError:
            If input list lengths differ, or ``n_jobs`` or ``chunk_size`` is
            less than one.
        """

        results: list[Dataset[along_track_fields] | None] = [None] * len(latitudes)
        for index, result in self.geographic_point_in_r_dt_stream(
            fields=fields,
            latitudes=latitudes,
            longitudes=longitudes,
            dates=dates,
            radius=radius,
            time_window=time_window,
            missions=missions,
            n_jobs=n_jobs,
            chunk_size=chunk_size,
        ):
            results[index] = result
        yield from results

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
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream indexed spatial-temporal query results as workers finish."""
        query_spec, params_batch, basin_ids = self._build_basin_query_batch(
            latitudes=latitudes,
            longitudes=longitudes,
            dates=dates,
            time_window=time_window,
            missions=missions,
            sql_with_missions=self._along_track_spatiotemporal_query,
            sql_without_missions=self._along_track_spatiotemporal_without_mission_query,
            extra_params={"distance": radius},
        )
        return self.execute_batch_read_query_stream(
            query_spec=query_spec,
            fields=fields,
            params_batch=params_batch,
            plan=_plan_by_basin(basin_ids, n_jobs=n_jobs, chunk_size=chunk_size),
            dataset_name="along_track",
        )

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
        """
        Return up to ``n_points`` nearest eligible along-track observations.

        Observations are ranked by ascending WGS84 ellipsoidal distance in meters
        after time, mission, connected-basin, and optional radius filtering.
        Exact distance ties are broken by ascending ``date_time``, then
        ``latitude``, then stored ``longitude``, including selection at the
        requested neighbor-count cutoff.

        :param fields:
            Requested along-track fields. ``distance`` is always included,
            even if omitted here. Requested ``delta_t`` is signed seconds from
            ``date - date_time`` (center minus observation).
        :param latitude:
            Query-center latitude in degrees.
        :param longitude:
            Query-center longitude in degrees.
        :param date:
            Center of the temporal window.
        :param time_window:
            Temporal half-width; defaults to ten days. Both endpoints of
            ``[date - time_window, date + time_window]`` are included.
        :param missions:
            Canonical mission names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :param max_radius:
            Inclusive WGS84 ellipsoidal distance cap in meters; must be finite
            and non-negative. ``None`` (default) leaves distance unbounded.
        :param n_points:
            Maximum neighbors to return; defaults to ``3``.
        :returns:
            A :class:`Dataset <OceanDB.ocean_data.dataset.Dataset>` with up to
            ``n_points`` rows in the order above, including ``distance``, or ``None``
            if no observations match.
        :raises ValueError:
            If ``max_radius`` is negative, NaN, or infinite.
        """

        return next(
            self.geographic_nearest_neighbors_batch(
                fields=fields,
                latitudes=[latitude],
                longitudes=[longitude],
                dates=[date],
                time_window=time_window,
                missions=missions,
                n_points=n_points,
                max_radius=max_radius,
            )
        )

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
        """
        Query up to ``n_points`` nearest observations for each input center.

        Each center uses :meth:`geographic_nearest_neighbors` semantics,
        including WGS84 ellipsoidal ranking, exact tie-breaking, filtering,
        and the signed meaning of requested ``delta_t``.

        :param fields:
            Requested along-track fields; ``distance`` is always included.
        :param latitudes:
            Query-center latitudes in degrees.
        :param longitudes:
            Query-center longitudes in degrees, paired with latitudes by index.
        :param dates:
            Temporal centers, paired with coordinates by index.
        :param time_window:
            Inclusive temporal half-width around each date; defaults to ten days.
        :param missions:
            Canonical mission names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :param max_radius:
            Inclusive WGS84 ellipsoidal distance cap in meters; must be finite
            and non-negative. ``None`` (default) leaves distance unbounded.
        :param n_points:
            Maximum neighbors per center; defaults to ``3``.
        :param n_jobs:
            Number of worker jobs, at least one; defaults to ``1``.
        :param chunk_size:
            Maximum centers per basin-homogeneous chunk, at least one;
            defaults to ``16``.
        :returns:
            A generator yielding one Dataset or ``None`` per center in input
            order. ``None`` means no matching observations; empty input lists
            yield no results.
        :raises ValueError:
            If input list lengths differ, ``n_jobs`` or ``chunk_size`` is less
            than one, or ``max_radius`` is negative, NaN, or infinite.
        """

        results: list[Dataset[along_track_fields] | None] = [None] * len(latitudes)
        for index, result in self.geographic_nearest_neighbors_stream(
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
        ):
            results[index] = result
        yield from results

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
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream indexed nearest-neighbor results as workers finish.

        :param max_radius:
            Inclusive WGS84 distance cap in meters; must be finite and
            non-negative. ``None`` (default) leaves distance unbounded.
        :param n_points: Maximum neighbors per center; defaults to ``3``.
        """
        query_spec, params_batch, basin_ids = self._build_basin_query_batch(
            latitudes=latitudes,
            longitudes=longitudes,
            dates=dates,
            time_window=time_window,
            missions=missions,
            sql_with_missions=self._along_track_nearest_neighbor_query,
            sql_without_missions=self._along_track_nearest_neighbor_without_mission_query,
            mandatory_fields=["distance"],
            extra_params={"max_radius": max_radius, "n_points": n_points},
        )
        return self.execute_batch_read_query_stream(
            query_spec=query_spec,
            fields=fields,
            params_batch=params_batch,
            plan=_plan_by_basin(basin_ids, n_jobs=n_jobs, chunk_size=chunk_size),
            dataset_name="along_track",
        )

    def _build_basin_query_batch(
        self,
        *,
        latitudes: list[float],
        longitudes: list[float],
        dates: list[datetime],
        time_window: timedelta,
        missions: list[Mission] | None,
        sql_with_missions: str,
        sql_without_missions: str,
        mandatory_fields: list[along_track_fields] | None = None,
        extra_params: dict[str, Any] | None = None,
    ) -> tuple[QuerySpec[along_track_fields], list[dict[str, Any]], list[int]]:
        sql_file = sql_without_missions if missions is None else sql_with_missions
        query_spec: QuerySpec[along_track_fields] = QuerySpec(
            sql_template=self.load_sql_file(sql_file),
            schema=along_track_schema,
            mandatory_fields=mandatory_fields or [],
        )
        basin_ids = [
            self.basin_mask_lookup.lookup(latitude, longitude)
            for latitude, longitude in zip(latitudes, longitudes, strict=True)
        ]
        connected_basin_ids = [
            self.basin_connections.connection_map[basin_id] for basin_id in basin_ids
        ]
        params_batch = []
        for latitude, longitude, date, connected_ids in zip(
            latitudes, longitudes, dates, connected_basin_ids, strict=True
        ):
            params = {
                "longitude": longitude,
                "latitude": latitude,
                "central_date_time": date,
                "time_delta": time_window,
                "connected_basin_ids": connected_ids,
            }
            if missions is not None:
                params["missions"] = missions
            if extra_params:
                params.update(extra_params)
            params_batch.append(params)
        return query_spec, params_batch, basin_ids


class AlongTrack:
    """Query along-track observations through a selectable backend.

    Dates follow the UTC-naive convention and are forwarded unchanged. The
    indexed backend rejects timezone-bearing dates; this facade does not
    normalize them. Ordered batch generators are not necessarily lazy:
    PostgreSQL buffers all results before yielding.

    Common input validation occurs before delegation. Backend-specific errors
    propagate; indexed queries can also raise ``RuntimeError`` for conflicting
    active streams or source changes.

    :param config:
        Configuration for the default PostgreSQL backend only. If omitted,
        that backend loads ``Config()`` using the existing ``.env`` configuration.
    :param backend:
        An :class:`AlongTrackBackend` implementation; defaults to PostgreSQL.
        The local indexed backend is available from
        :mod:`OceanDB.data_access.indexed_along_track`.
    :raises ValueError:
        If both ``config`` and ``backend`` are supplied.
    :raises TypeError:
        If the selected backend lacks either callable streaming query method.
    """

    def __init__(
        self, config: Config | None = None, *, backend: AlongTrackBackend | None = None
    ) -> None:
        if config is not None and backend is not None:
            raise ValueError("config is only used with the default PostgreSQL backend")
        self.backend: AlongTrackBackend = (
            PostgreSQLAlongTrackBackend(config=config) if backend is None else backend
        )
        for method_name in (
            "geographic_point_in_r_dt_stream",
            "geographic_nearest_neighbors_stream",
        ):
            if not callable(getattr(self.backend, method_name, None)):
                raise TypeError(
                    f"AlongTrack backend must provide callable {method_name}"
                )

    def _postgresql(self, operation: str) -> PostgreSQLAlongTrackBackend:
        if not isinstance(self.backend, PostgreSQLAlongTrackBackend):
            raise AlongTrackCapabilityError(
                f"{operation} is only available with the PostgreSQL AlongTrack backend"
            )
        return self.backend

    @property
    def postgresql_backend(self) -> PostgreSQLAlongTrackBackend:
        """Expose database access and controls for a PostgreSQL backend.

        :returns:
            The selected :class:`PostgreSQLAlongTrackBackend` instance.
        :raises AlongTrackCapabilityError:
            If the selected backend is not PostgreSQL.
        """
        return self._postgresql("PostgreSQL database access")

    @staticmethod
    def _guard_query_inputs(
        fields: list[along_track_fields],
        radius: float | None,
        time_window: timedelta,
        radius_name: str = "radius",
    ) -> list[along_track_fields]:
        """Validate common query inputs and capture a stable field projection."""
        if radius is not None and (not isfinite(radius) or radius < 0):
            raise ValueError(f"{radius_name} must be finite and non-negative")
        if time_window < timedelta(0):
            raise ValueError("time_window must be nonnegative")
        unknown = set(fields).difference(along_track_schema)
        if unknown:
            raise ValueError(f"Unknown AlongTrack fields: {sorted(unknown)}")
        return fields.copy()

    @staticmethod
    def _guard_n_points(n_points: int) -> None:
        """Reject invalid nearest-neighbor counts before invoking a backend.

        :param n_points: Requested maximum neighbors per center.
        :raises ValueError: If the count is not a positive integer.
        """
        if isinstance(n_points, bool) or not isinstance(n_points, int) or n_points < 1:
            raise ValueError("n_points must be a positive integer")

    @staticmethod
    def _guard_batch(
        latitudes: list[float],
        longitudes: list[float],
        dates: list[datetime],
        n_jobs: int,
        chunk_size: int,
    ) -> None:
        """Reject malformed batches before invoking a backend.

        :param latitudes: Query-center latitudes.
        :param longitudes: Query-center longitudes.
        :param dates: Query-center datetimes.
        :param n_jobs: Requested worker count.
        :param chunk_size: Requested chunk size.
        :raises ValueError: If lengths differ or either limit is nonpositive.
        """
        if n_jobs < 1:
            raise ValueError("n_jobs must be at least 1")
        if chunk_size < 1:
            raise ValueError("chunk_size must be at least 1")
        if len(latitudes) != len(longitudes) or len(latitudes) != len(dates):
            raise ValueError("latitudes, longitudes, and dates must have equal lengths")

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
        """Return observations within an inclusive radius and time window.

        Observations must pass the time, mission, and connected-basin filters.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested, in WGS84 ellipsoidal meters. Requested ``delta_t`` is
            signed seconds from ``date - observation.date_time``: positive for
            earlier observations and negative for later ones.
        :param latitude:
            Query-center latitude in degrees.
        :param longitude:
            Query-center longitude in degrees.
        :param date:
            Temporal center using the UTC-naive convention.
        :param radius:
            Inclusive WGS84 ellipsoidal radius in meters; must be finite and
            nonnegative, including zero. Defaults to ``500_000.0`` (500 km).
        :param time_window:
            Nonnegative ``timedelta`` half-width; defaults to ten days.
            Both endpoints of ``[date - time_window, date + time_window]``
            are included.
        :param missions:
            Canonical literal names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :returns:
            A :class:`Dataset <OceanDB.ocean_data.dataset.Dataset>` containing
            the requested fields, with unspecified row order, or ``None`` if no
            observations match.
        :raises ValueError:
            Before delegation, if fields are unknown, ``time_window`` is
            negative, or ``radius`` is negative, NaN, or infinite.
        """
        fields = self._guard_query_inputs(fields, radius, time_window)
        return self.backend.geographic_point_in_r_dt(
            fields, latitude, longitude, date, radius, time_window, missions
        )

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
        """Return one radius-window result per center, in input order.

        Equally sized coordinate and date lists are paired by index, not
        expanded into a Cartesian grid. Each center uses
        :meth:`geographic_point_in_r_dt` selection semantics.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested, in WGS84 ellipsoidal meters. Requested ``delta_t`` is
            signed seconds from ``date - observation.date_time``: positive for
            earlier observations and negative for later ones.
        :param latitudes:
            Query-center latitudes in degrees.
        :param longitudes:
            Query-center longitudes in degrees, paired with latitudes by index.
        :param dates:
            UTC-naive temporal centers, paired with coordinates by index.
        :param radius:
            Inclusive WGS84 ellipsoidal radius in meters; must be finite and
            nonnegative, including zero. Defaults to ``500_000.0`` (500 km).
        :param time_window:
            Nonnegative ``timedelta`` half-width; defaults to ten days.
            Both endpoints of each ``[date - time_window, date + time_window]``
            are included.
        :param missions:
            Canonical literal names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :param n_jobs:
            PostgreSQL worker limit, at least one; defaults to ``1``.
            Indexed batches require ``1``.
        :param chunk_size:
            Maximum centers per basin-homogeneous PostgreSQL chunk, at least
            one; defaults to ``16``. Indexed batches ignore it after validation.
        :returns:
            A generator yielding one Dataset of requested fields or ``None``
            per center in input order. Dataset row order is unspecified.
            ``None`` means no matching observations; empty lists yield nothing.
        :raises ValueError:
            Before delegation, if fields are unknown, list lengths differ,
            ``time_window`` is negative, ``radius`` is negative, NaN, or infinite,
            or ``n_jobs`` or ``chunk_size`` is less than one. Indexed batches
            also reject ``n_jobs`` other than ``1``.
        """
        fields = self._guard_query_inputs(fields, radius, time_window)
        self._guard_batch(latitudes, longitudes, dates, n_jobs, chunk_size)
        return self.backend.geographic_point_in_r_dt_batch(
            fields,
            latitudes,
            longitudes,
            dates,
            radius,
            time_window,
            missions,
            n_jobs=n_jobs,
            chunk_size=chunk_size,
        )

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
        """Return up to ``n_points`` nearest eligible observations.

        Observations must pass the time, mission, connected-basin, and optional
        radius filters. Rows are sorted by ascending WGS84 ellipsoidal distance,
        then ``date_time``, ``latitude``, and stored ``longitude``. This ordering
        also breaks ties at the neighbor-count cutoff.

        :param fields:
            Requested along-track fields. ``distance`` in meters is always
            included, even if omitted here. Requested ``delta_t`` is signed
            seconds from ``date - observation.date_time``: positive for earlier
            observations and negative for later ones.
        :param latitude:
            Query-center latitude in degrees.
        :param longitude:
            Query-center longitude in degrees.
        :param date:
            Temporal center using the UTC-naive convention.
        :param time_window:
            Nonnegative ``timedelta`` half-width; defaults to ten days.
            Both endpoints of ``[date - time_window, date + time_window]``
            are included.
        :param missions:
            Canonical literal names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :param n_points:
            Maximum neighbors; a positive Python ``int``, not ``bool``.
            Defaults to ``3``.
        :param max_radius:
            Inclusive WGS84 ellipsoidal distance cap in meters; must be finite
            and nonnegative, including zero. ``None`` (default) is unbounded.
        :returns:
            A :class:`Dataset <OceanDB.ocean_data.dataset.Dataset>` with at most
            ``n_points`` rows in the order above, including ``distance``, or
            ``None`` if no observations are eligible.
        :raises ValueError:
            Before delegation, if fields are unknown, ``n_points`` is invalid,
            ``time_window`` is negative, or ``max_radius`` is negative, NaN, or
            infinite.
        """
        self._guard_n_points(n_points)
        fields = self._guard_query_inputs(fields, max_radius, time_window, "max_radius")
        return self.backend.geographic_nearest_neighbors(
            fields,
            latitude,
            longitude,
            date,
            time_window,
            missions,
            n_points=n_points,
            max_radius=max_radius,
        )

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
        """Return up to ``n_points`` neighbors per center, in input order.

        Equally sized coordinate and date lists are paired by index, not
        expanded into a Cartesian grid. Each center uses
        :meth:`geographic_nearest_neighbors` filtering, ranking, and cutoff
        tie-breaking.

        :param fields:
            Requested along-track fields. WGS84 ellipsoidal ``distance`` in
            meters is always included. Requested ``delta_t`` is signed seconds
            from ``date - observation.date_time``: positive for earlier
            observations and negative for later ones.
        :param latitudes:
            Query-center latitudes in degrees.
        :param longitudes:
            Query-center longitudes in degrees, paired with latitudes by index.
        :param dates:
            UTC-naive temporal centers, paired with coordinates by index.
        :param time_window:
            Nonnegative ``timedelta`` half-width; defaults to ten days.
            Both endpoints of each ``[date - time_window, date + time_window]``
            are included.
        :param missions:
            Canonical literal names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :param n_points:
            Maximum neighbors per center; a positive Python ``int``, not
            ``bool``. Defaults to ``3``.
        :param max_radius:
            Inclusive WGS84 ellipsoidal distance cap in meters; must be finite
            and nonnegative, including zero. ``None`` (default) is unbounded.
        :param n_jobs:
            PostgreSQL worker limit, at least one; defaults to ``1``.
            Indexed batches require ``1``.
        :param chunk_size:
            Maximum centers per basin-homogeneous PostgreSQL chunk, at least
            one; defaults to ``16``. Indexed batches ignore it after validation.
        :returns:
            A generator yielding one Dataset or ``None`` per center in input
            order. Each Dataset has at most ``n_points`` rows in nearest-neighbor
            order and includes ``distance``. ``None`` means no eligible
            observations; empty lists yield nothing.
        :raises ValueError:
            Before delegation, if fields are unknown, list lengths differ,
            ``n_points`` is invalid, ``time_window`` is negative, ``max_radius``
            is negative, NaN, or infinite, or ``n_jobs`` or ``chunk_size`` is
            less than one. Indexed batches also reject ``n_jobs`` other than
            ``1``.
        """
        self._guard_n_points(n_points)
        fields = self._guard_query_inputs(fields, max_radius, time_window, "max_radius")
        self._guard_batch(latitudes, longitudes, dates, n_jobs, chunk_size)
        return self.backend.geographic_nearest_neighbors_batch(
            fields,
            latitudes,
            longitudes,
            dates,
            time_window,
            missions,
            n_points=n_points,
            max_radius=max_radius,
            n_jobs=n_jobs,
            chunk_size=chunk_size,
        )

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
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream radius-window results with input indices in completion order.

        Equally sized coordinate and date lists are paired by index, not
        expanded into a Cartesian grid. Each center uses
        :meth:`geographic_point_in_r_dt` selection semantics. Close a partially
        consumed generator to release backend resources.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested, in WGS84 ellipsoidal meters. Requested ``delta_t`` is
            signed seconds from ``date - observation.date_time``: positive for
            earlier observations and negative for later ones.
        :param latitudes:
            Query-center latitudes in degrees.
        :param longitudes:
            Query-center longitudes in degrees, paired with latitudes by index.
        :param dates:
            UTC-naive temporal centers, paired with coordinates by index.
        :param radius:
            Inclusive WGS84 ellipsoidal radius in meters; must be finite and
            nonnegative, including zero. Defaults to ``500_000.0`` (500 km).
        :param time_window:
            Nonnegative ``timedelta`` half-width; defaults to ten days.
            Both endpoints of each ``[date - time_window, date + time_window]``
            are included.
        :param missions:
            Canonical literal names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :param n_jobs:
            PostgreSQL worker limit or indexed query-thread count, at least
            one; defaults to ``4``.
        :param chunk_size:
            Maximum centers per basin-homogeneous PostgreSQL chunk, or
            outstanding centers per indexed worker; at least one, defaults to
            ``16``. Indexed streams bound the total outstanding centers,
            including buffered results, by ``n_jobs * chunk_size``.
        :returns:
            A generator yielding ``(input_index, Dataset | None)`` once per
            center in completion order, with zero-based input indices. Each
            Dataset contains the requested fields with unspecified row order.
            ``None`` means no matching observations; empty lists yield nothing.
        :raises ValueError:
            Before delegation, if fields are unknown, list lengths differ,
            ``time_window`` is negative, ``radius`` is negative, NaN, or infinite,
            or ``n_jobs`` or ``chunk_size`` is less than one.
        """
        fields = self._guard_query_inputs(fields, radius, time_window)
        self._guard_batch(latitudes, longitudes, dates, n_jobs, chunk_size)
        return self.backend.geographic_point_in_r_dt_stream(
            fields,
            latitudes,
            longitudes,
            dates,
            radius,
            time_window,
            missions,
            n_jobs=n_jobs,
            chunk_size=chunk_size,
        )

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
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream nearest-neighbor results with indices in completion order.

        Equally sized coordinate and date lists are paired by index, not
        expanded into a Cartesian grid. Each center uses
        :meth:`geographic_nearest_neighbors` filtering, ranking, and cutoff
        tie-breaking. Close a partially consumed generator to release backend
        resources.

        :param fields:
            Requested along-track fields. WGS84 ellipsoidal ``distance`` in
            meters is always included. Requested ``delta_t`` is signed seconds
            from ``date - observation.date_time``: positive for earlier
            observations and negative for later ones.
        :param latitudes:
            Query-center latitudes in degrees.
        :param longitudes:
            Query-center longitudes in degrees, paired with latitudes by index.
        :param dates:
            UTC-naive temporal centers, paired with coordinates by index.
        :param time_window:
            Nonnegative ``timedelta`` half-width; defaults to ten days.
            Both endpoints of each ``[date - time_window, date + time_window]``
            are included.
        :param missions:
            Canonical literal names from ``Mission``; ``None`` (default) selects
            all missions, while ``[]`` selects none.
        :param n_points:
            Maximum neighbors per center; a positive Python ``int``, not
            ``bool``. Defaults to ``3``.
        :param max_radius:
            Inclusive WGS84 ellipsoidal distance cap in meters; must be finite
            and nonnegative, including zero. ``None`` (default) is unbounded.
        :param n_jobs:
            PostgreSQL worker limit or indexed query-thread count, at least
            one; defaults to ``4``.
        :param chunk_size:
            Maximum centers per basin-homogeneous PostgreSQL chunk, or
            outstanding centers per indexed worker; at least one, defaults to
            ``16``. Indexed streams bound the total outstanding centers,
            including buffered results, by ``n_jobs * chunk_size``.
        :returns:
            A generator yielding ``(input_index, Dataset | None)`` once per
            center in completion order, with zero-based input indices. Each
            Dataset has at most ``n_points`` rows in nearest-neighbor order and
            includes ``distance``. ``None`` means no eligible observations;
            empty lists yield nothing.
        :raises ValueError:
            Before delegation, if fields are unknown, list lengths differ,
            ``n_points`` is invalid, ``time_window`` is negative, ``max_radius``
            is negative, NaN, or infinite, or ``n_jobs`` or ``chunk_size`` is
            less than one.
        """
        self._guard_n_points(n_points)
        fields = self._guard_query_inputs(fields, max_radius, time_window, "max_radius")
        self._guard_batch(latitudes, longitudes, dates, n_jobs, chunk_size)
        return self.backend.geographic_nearest_neighbors_stream(
            fields,
            latitudes,
            longitudes,
            dates,
            time_window,
            missions,
            n_points=n_points,
            max_radius=max_radius,
            n_jobs=n_jobs,
            chunk_size=chunk_size,
        )

    def start_debug(self, query_observer: QueryObserver) -> None:
        """Enable a PostgreSQL callback before query execution.

        :param query_observer:
            Callback taking three arguments: the psycopg SQL composition,
            parameter mapping, and rendered SQL string. Batch execution calls
            it per chunk with the first center's parameter mapping, not once
            per center. Calls can be concurrent across workers.
        :raises AlongTrackCapabilityError:
            If the selected backend is not PostgreSQL.
        """
        self._postgresql("SQL observation").start_debug(query_observer)

    def stop_debug(self) -> None:
        """Disable the PostgreSQL query-observation callback.

        :raises AlongTrackCapabilityError:
            If the selected backend is not PostgreSQL.
        """
        self._postgresql("SQL observation").stop_debug()
