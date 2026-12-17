from datetime import datetime, timedelta
from functools import cached_property
from math import isfinite
from threading import Event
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
    """Describe along-track queries for central points, batches, and streams.

    Backends return a Dataset or ``None`` using the filtering, fields, and
    ordering described by ``AlongTrack``. SQL execution and database ownership
    are not part of this interface.

    ``AlongTrack`` checks and copies the requested fields before calling a
    backend. It also checks that ``n_points`` is a positive integer.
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
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream radius-window results with indices in backend-defined order.

        For each central point, yield ``(index, dataset)`` or ``(index, None)``
        if no data is found. Empty input yields nothing.

        Close the generator to free backend resources. Setting ``cancel_event``
        requests a stop; observed cancellation raises ``CancelledError``.
        Closing or cancelling waits for running native work to finish.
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
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream nearest-neighbor results with indices in backend-defined order.

        For each central point, yield ``(index, dataset)`` or ``(index, None)``
        if no data is found. Empty input yields nothing.

        Close the generator to free backend resources. Setting ``cancel_event``
        requests a stop; observed cancellation raises ``CancelledError``.
        Closing or cancelling waits for running native work to finish.
        """
        ...


class AlongTrackCapabilityError(NotImplementedError):
    """The selected along-track backend does not support this operation."""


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
        """Return observations within a radius and time window of a central point.

        Included points must also match the mission and connected-basin filters.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested, in WGS84 ellipsoidal meters. ``delta_t``, when requested,
            is signed seconds: the central date minus the observation date.
        :param latitude:
            Latitude of the central point, in degrees.
        :param longitude:
            Longitude of the central point, in degrees.
        :param date:
            Datetime of the central point, assumed to be UTC-naive.
        :param radius:
            Radius of points to include, as a WGS84 ellipsoidal radius in meters.
            Points on the boundary are included.
        :param time_window:
            ``timedelta`` half-width. Included points will be in the inclusive
            range ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :returns:
            A Dataset of matching points with the requested fields, in no
            specified row order, or ``None`` if no data is found.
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
        """Return radius-window results for central points in input order.

        latitudes, longitudes, and dates must have the same length. Items at the
        same index form one query point. Each query uses the filters and fields
        described by :meth:`geographic_point_in_r_dt`.

        All results are buffered before the first result is yielded.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested.
        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
            Dates are assumed to be UTC-naive.
        :param radius:
            Radius of points to include, as a WGS84 ellipsoidal radius in meters.
            Points on the boundary are included.
        :param time_window:
            ``timedelta`` half-width. Included points will be in the inclusive
            range ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_jobs:
            Maximum number of PostgreSQL workers to use. If ``n_jobs`` is 1,
            queries run without workers.
        :param chunk_size:
            Maximum number of queries per PostgreSQL chunk. Queries in a chunk
            share the same lookup basin.
        :returns:
            One Dataset per central point, in input order, or ``None`` if no
            data is found. Dataset row order is unspecified. Empty lists yield
            nothing.
        :raises ValueError:
            If latitudes, longitudes, and dates have different lengths.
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
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream radius-window results with input indices in completion order.

        latitudes, longitudes, and dates must have the same length. Each query
        uses the filters and fields described by :meth:`geographic_point_in_r_dt`.
        Close the generator to free resources and wait for running database
        calls to finish.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested.
        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
            Dates are assumed to be UTC-naive.
        :param radius:
            Radius of points to include, as a WGS84 ellipsoidal radius in meters.
            Points on the boundary are included.
        :param time_window:
            ``timedelta`` half-width. Included points will be in the inclusive
            range ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_jobs:
            Maximum number of PostgreSQL workers to use. If ``n_jobs`` is 1,
            queries run without workers.
        :param chunk_size:
            Maximum number of queries per chunk, grouped by lookup basin.
            At most ``n_jobs * chunk_size`` central points are running or
            buffered. This is a count limit, not a byte limit.
        :param cancel_event:
            Signal to cancel work. Pending work stops, and cancellation waits
            for running database calls to finish.
        :returns:
            Per central point, yields ``(index, dataset)`` in completion order.
            The index is zero-based. If no data is found, yields
            ``(index, None)``. Empty lists yield nothing.
        :raises ValueError:
            If latitudes, longitudes, and dates have different lengths.
        :raises CancelledError:
            During iteration, if ``cancel_event`` is set.
        """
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
            cancel_event=cancel_event,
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
        """Return up to ``n_points`` nearest observations around a central point.

        Included points must match the time, mission, connected-basin, and
        optional ``max_radius`` filters. Points are sorted by increasing WGS84
        ellipsoidal distance, then ``date_time``, ``latitude``, and stored
        ``longitude``. This order also decides which tied points are included
        at the ``n_points`` cutoff.

        :param fields:
            Requested along-track fields. WGS84 ellipsoidal ``distance`` in
            meters is always included. ``delta_t``, when requested, is signed
            seconds: the central date minus the observation date.
        :param latitude:
            Latitude of the central point, in degrees.
        :param longitude:
            Longitude of the central point, in degrees.
        :param date:
            Datetime of the central point, assumed to be UTC-naive.
        :param time_window:
            ``timedelta`` half-width. Included points will be in the inclusive
            range ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_points:
            Maximum number of nearest points to return.
        :param max_radius:
            Maximum WGS84 ellipsoidal distance in meters, including the boundary.
            ``None`` (default) applies no distance limit.
        :returns:
            A Dataset of up to ``n_points`` matching points in the order above,
            including ``distance``, or ``None`` if no data is found.
        :raises KeyError:
            If a requested field is not in the along-track schema.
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
        """Return nearest-neighbor results for central points in input order.

        latitudes, longitudes, and dates must have the same length. Items at the
        same index form one query point. Each query uses the filters, fields,
        and ordering described by :meth:`geographic_nearest_neighbors`.

        All results are buffered before the first result is yielded.

        :param fields:
            Requested along-track fields. ``distance`` is always included.
        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
            Dates are assumed to be UTC-naive.
        :param time_window:
            ``timedelta`` half-width. Included points will be in the inclusive
            range ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_points:
            Maximum number of nearest points to return per central point.
        :param max_radius:
            Maximum WGS84 ellipsoidal distance in meters, including the boundary.
            ``None`` (default) applies no distance limit.
        :param n_jobs:
            Maximum number of PostgreSQL workers to use. If ``n_jobs`` is 1,
            queries run without workers.
        :param chunk_size:
            Maximum number of queries per PostgreSQL chunk. Queries in a chunk
            share the same lookup basin.
        :returns:
            One Dataset per central point, in input order, or ``None`` if no
            data is found. Each Dataset has up to ``n_points`` rows in
            nearest-neighbor order and includes ``distance``. Empty lists yield
            nothing.
        :raises ValueError:
            If latitudes, longitudes, and dates have different lengths.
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
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream nearest-neighbor results with input indices in completion order.

        latitudes, longitudes, and dates must have the same length. Each query
        uses the filters, fields, and ordering described by
        :meth:`geographic_nearest_neighbors`. Close the generator to free
        resources and wait for running database calls to finish.

        :param fields:
            Requested along-track fields. ``distance`` is always included.
        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
            Dates are assumed to be UTC-naive.
        :param time_window:
            ``timedelta`` half-width. Included points will be in the inclusive
            range ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_points:
            Maximum number of nearest points to return per central point.
        :param max_radius:
            Maximum WGS84 ellipsoidal distance in meters, including the boundary.
            ``None`` (default) applies no distance limit.
        :param n_jobs:
            Maximum number of PostgreSQL workers to use. If ``n_jobs`` is 1,
            queries run without workers.
        :param chunk_size:
            Maximum number of queries per chunk, grouped by lookup basin.
            At most ``n_jobs * chunk_size`` central points are running or
            buffered. This is a count limit, not a byte limit.
        :param cancel_event:
            Signal to cancel work. Pending work stops, and cancellation waits
            for running database calls to finish.
        :returns:
            Per central point, yields ``(index, dataset)`` in completion order,
            with up to ``n_points`` rows in nearest-neighbor order and
            ``distance`` included. The index is zero-based. If no data is found,
            yields ``(index, None)``. Empty lists yield nothing.
        :raises ValueError:
            If latitudes, longitudes, and dates have different lengths.
        :raises CancelledError:
            During iteration, if ``cancel_event`` is set.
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
            cancel_event=cancel_event,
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
    """Query along-track observations around central points using a backend.

    Dates are assumed to be UTC-naive and are passed to the backend unchanged.
    The indexed backend rejects dates with timezones; this class does not
    convert them. An empty mission list selects no points.

    Radius queries include ``distance`` only when requested; nearest-neighbor
    queries always include it. Distances use the WGS84 ellipsoid, in meters.
    ``delta_t``, when requested, is signed seconds: the central date minus the
    observation date.

    PostgreSQL batches buffer all results before yielding them in input order.
    PostgreSQL streams use completion order; indexed streams use input order.
    Close a partially used stream to free resources. Closing or cancelling waits
    for running native work,
    including database calls and indexed window preparation, to finish.

    Common inputs are checked before calling the backend. Backend errors are
    passed through. Indexed queries can raise ``RuntimeError`` if another
    stream is active or source files have changed.

    :param config:
        Configuration for the default PostgreSQL backend. If omitted, it uses
        ``Config()`` with the existing ``.env`` configuration.
    :param backend:
        Backend to use for queries. Defaults to PostgreSQL. The local indexed
        backend is available from
        :mod:`OceanDB.data_access.indexed_along_track`.
    :raises ValueError:
        If both ``config`` and ``backend`` are given.
    :raises TypeError:
        If the backend is missing either callable streaming query method.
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
        """Return the PostgreSQL backend for database access and controls.

        :returns:
            The PostgreSQL backend used by this object.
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
        """Check query inputs and copy the requested fields."""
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
        """Check the number of nearest points before calling the backend.

        :param n_points:
            Maximum number of nearest points to return per central point.
        :raises ValueError:
            If ``n_points`` is not a positive integer, or is a boolean.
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
        """Check batch lengths and worker settings before calling the backend.

        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
        :param n_jobs:
            Number of workers or threads to use.
        :param chunk_size:
            Number of queries per PostgreSQL chunk or outstanding central points
            per indexed worker.
        :raises ValueError:
            If list lengths differ, or ``n_jobs`` or ``chunk_size`` is not a
            positive integer. Booleans are not accepted.
        """
        if isinstance(n_jobs, bool) or not isinstance(n_jobs, int) or n_jobs < 1:
            raise ValueError("n_jobs must be at least 1 (a positive integer)")
        if (
            isinstance(chunk_size, bool)
            or not isinstance(chunk_size, int)
            or chunk_size < 1
        ):
            raise ValueError("chunk_size must be at least 1 (a positive integer)")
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
        """Return observations within a radius and time window of a central point.

        Included points must also match the mission and connected-basin filters.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested, in WGS84 ellipsoidal meters. ``delta_t``, when requested,
            is signed seconds: the central date minus the observation date.
        :param latitude:
            Latitude of the central point, in degrees.
        :param longitude:
            Longitude of the central point, in degrees.
        :param date:
            Datetime of the central point, assumed to be UTC-naive.
        :param radius:
            Radius of points to include, as a WGS84 ellipsoidal radius in meters.
            Must be finite and nonnegative. Points on the boundary are included.
        :param time_window:
            Nonnegative ``timedelta`` half-width.
            Included points will be in the inclusive range
            ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :returns:
            A Dataset of matching points with the requested fields, in no
            specified row order, or ``None`` if no data is found.
        :raises ValueError:
            Before delegation, if fields are unknown, ``time_window`` is negative,
            or ``radius`` is negative, NaN, or infinite.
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
        """Return radius-window results for central points in input order.

        latitudes, longitudes, and dates must have the same length. Items at the
        same index form one query point, not a grid. Each query uses the filters
        and fields described by :meth:`geographic_point_in_r_dt`.

        PostgreSQL buffers all results before the first result is yielded.

        :param fields:
            Requested along-track fields. ``distance`` is included only when
            requested.
        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
            Dates are assumed to be UTC-naive.
        :param radius:
            Radius of points to include, as a WGS84 ellipsoidal radius in meters.
            Must be finite and nonnegative. Points on the boundary are included.
        :param time_window:
            Nonnegative ``timedelta`` half-width.
            Included points will be in the inclusive range
            ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_jobs:
            Maximum number of PostgreSQL workers to use. If ``n_jobs`` is 1,
            queries run without workers. Indexed batches require ``n_jobs=1``.
        :param chunk_size:
            Maximum number of queries per PostgreSQL chunk, grouped by lookup
            basin. Indexed batches ignore this after it is checked.
        :returns:
            One Dataset per central point, in input order, or ``None`` if no
            data is found. Dataset row order is unspecified. Empty lists yield
            nothing.
        :raises ValueError:
            Before delegation, if fields are unknown, list lengths differ,
            ``time_window`` is negative, ``radius`` is negative, NaN, or infinite,
            or ``n_jobs`` or ``chunk_size`` is not a positive integer.
            Indexed batches also reject ``n_jobs`` other than ``1``.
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
        """Return up to ``n_points`` nearest observations around a central point.

        Included points must match the time, mission, connected-basin, and
        optional ``max_radius`` filters. Points are sorted by increasing WGS84
        ellipsoidal distance, then ``date_time``, ``latitude``, and stored
        ``longitude``. This order also decides which tied points are included
        at the ``n_points`` cutoff.

        :param fields:
            Requested along-track fields. WGS84 ellipsoidal ``distance`` in
            meters is always included. ``delta_t``, when requested, is signed
            seconds: the central date minus the observation date.
        :param latitude:
            Latitude of the central point, in degrees.
        :param longitude:
            Longitude of the central point, in degrees.
        :param date:
            Datetime of the central point, assumed to be UTC-naive.
        :param time_window:
            Nonnegative ``timedelta`` half-width.
            Included points will be in the inclusive range
            ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_points:
            Maximum number of nearest points to return. Must be a positive
            integer, not a boolean.
        :param max_radius:
            Maximum WGS84 ellipsoidal distance in meters, including the boundary.
            Must be finite and nonnegative. ``None`` (default) applies no
            distance limit.
        :returns:
            A Dataset of up to ``n_points`` matching points in the order above,
            including ``distance``, or ``None`` if no data is found.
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
        """Return nearest-neighbor results for central points in input order.

        latitudes, longitudes, and dates must have the same length. Items at the
        same index form one query point, not a grid. Each query uses the filters,
        fields, and ordering described by :meth:`geographic_nearest_neighbors`.

        PostgreSQL buffers all results before the first result is yielded.

        :param fields:
            Requested along-track fields. ``distance`` is always included.
        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
            Dates are assumed to be UTC-naive.
        :param time_window:
            Nonnegative ``timedelta`` half-width.
            Included points will be in the inclusive range
            ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_points:
            Maximum number of nearest points to return per central point.
            Must be a positive integer, not a boolean.
        :param max_radius:
            Maximum WGS84 ellipsoidal distance in meters, including the boundary.
            Must be finite and nonnegative. ``None`` (default) applies no
            distance limit.
        :param n_jobs:
            Maximum number of PostgreSQL workers to use. If ``n_jobs`` is 1,
            queries run without workers. Indexed batches require ``n_jobs=1``.
        :param chunk_size:
            Maximum number of queries per PostgreSQL chunk, grouped by lookup
            basin. Indexed batches ignore this after it is checked.
        :returns:
            One Dataset per central point, in input order, or ``None`` if no
            data is found. Each Dataset has up to ``n_points`` rows in
            nearest-neighbor order and includes ``distance``. Empty lists yield
            nothing.
        :raises ValueError:
            Before delegation, if fields are unknown, list lengths differ,
            ``n_points`` is invalid, ``time_window`` is negative, ``max_radius``
            is negative, NaN, or infinite, or ``n_jobs`` or ``chunk_size`` is
            not a positive integer. Indexed batches also reject ``n_jobs``
            other than ``1``.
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
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream radius-window results with indices in backend-defined order.

        latitudes, longitudes, and dates are expected to be the same shape.
        Output datasets are yielded along with the index of the corresponding
        lat, lon, and date.

        If the returned generator object is closed, all used resources will be freed.

        :param fields:
            Requested along-track fields.
        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
        :param radius:
            Radius of points to include, as a WGS84 ellipsoidal radius in meters.
            Must be finite and nonnegative.
        :param time_window:
            Nonnegative ``timedelta`` half-width.
            Included points will be in the range ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions.
        :param n_jobs:
            Number of workers or threads to use.
            If ``n_jobs`` is 1, runs single-threaded
            without workers.
        :param chunk_size:
            Number of queries to run per worker at a time.
        :param cancel_event:
            Signal to cancel work, e.g. in case of an error.
        :returns:
            Per (lat,lon,date) query point, yields a 2-tuple
            (index, dataset) of all data points of the specified
            mission within ``radius`` meters and ``timedelta``.
            If no data is found in the region, will yield (index, None).
        :raises ValueError:
            Before delegation, if fields are unknown, list lengths differ,
            ``time_window`` is negative, ``radius`` is negative, NaN, or infinite,
            or ``n_jobs`` or ``chunk_size`` is not a positive integer.
        :raises CancelledError:
            When the backend observes cancellation at a work boundary.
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
            cancel_event=cancel_event,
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
        cancel_event: Event | None = None,
    ) -> Generator[tuple[int, Dataset[along_track_fields] | None], None, None]:
        """Stream nearest-neighbor results with indices in backend-defined order.

        latitudes, longitudes, and dates must have the same length. Output
        datasets are yielded with the index of the corresponding lat, lon,
        and date. Each query uses the filters, fields, and ordering described by
        :meth:`geographic_nearest_neighbors`.

        Close the generator to free resources. Closing or cancelling waits for
        running native work to finish. Reuse this object for sequential streams;
        do not query or refresh an indexed backend while a stream is active.

        :param fields:
            Requested along-track fields. ``distance`` is always included.
        :param latitudes:
            Latitude of the central point of each query, as a list of n items.
        :param longitudes:
            Longitude of the central point of each query, as a list of n items.
        :param dates:
            Datetime of the central point of each query, as a list of n items.
            Dates are assumed to be UTC-naive.
        :param time_window:
            Nonnegative ``timedelta`` half-width.
            Included points will be in the inclusive range
            ``[date - time_window, date + time_window]``.
        :param missions:
            List of satellite missions to pull data from. ``None`` (default)
            will use all known missions; ``[]`` selects none.
        :param n_points:
            Maximum number of nearest points to return per central point.
            Must be a positive integer, not a boolean.
        :param max_radius:
            Maximum WGS84 ellipsoidal distance in meters, including the boundary.
            Must be finite and nonnegative. ``None`` (default) applies no
            distance limit.
        :param n_jobs:
            Maximum number of PostgreSQL workers or indexed query threads.
            If ``n_jobs`` is 1, queries run single-threaded without workers.
        :param chunk_size:
            Maximum number of queries per PostgreSQL chunk, grouped by lookup
            basin, or executor buffer size per indexed worker. Indexed streams
            may prepare one extra center of read-ahead. This is a count limit,
            not a byte limit.
        :param cancel_event:
            Per-stream stop signal. Indexed streams check before preparing
            centers; already submitted work may finish and yield.
        :returns:
            Per central point, yields ``(index, dataset)`` in backend-defined
            order, with up to ``n_points`` rows in nearest-neighbor order and
            ``distance`` included. The index is zero-based. If no data is found,
            yields ``(index, None)``. Empty lists yield nothing.
        :raises ValueError:
            Before delegation, if fields are unknown, list lengths differ,
            ``n_points`` is invalid, ``time_window`` is negative, ``max_radius``
            is negative, NaN, or infinite, or ``n_jobs`` or ``chunk_size`` is
            not a positive integer.
        :raises CancelledError:
            When the backend observes cancellation at a work boundary.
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
            cancel_event=cancel_event,
        )

    def start_debug(self, query_observer: QueryObserver) -> None:
        """Call a debugging function before each PostgreSQL query chunk.

        :param query_observer:
            Function taking the psycopg SQL composition, query parameters, and
            rendered SQL string. Called once per chunk with the first central
            point's parameters, not once per point. Workers may call it at the
            same time.
        :raises AlongTrackCapabilityError:
            If the selected backend is not PostgreSQL.
        """
        self._postgresql("SQL observation").start_debug(query_observer)

    def stop_debug(self) -> None:
        """Stop calling the PostgreSQL debugging function.

        :raises AlongTrackCapabilityError:
            If the selected backend is not PostgreSQL.
        """
        self._postgresql("SQL observation").stop_debug()
