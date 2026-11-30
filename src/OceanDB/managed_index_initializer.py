from datetime import datetime
from typing import LiteralString, cast

from dateutil.relativedelta import relativedelta
from psycopg import sql

from OceanDB.managed_index_oceandb import ManagedIndexOceanDB
from OceanDB.managed_indices import PARTITIONED_ALONG_TRACK_INDEX_PATTERN
from OceanDB.query_spec import RawSpec


class ManagedIndexInitializer(ManagedIndexOceanDB):
    def _normalize_month_start(self, value: datetime) -> datetime:
        return value.replace(day=1, hour=0, minute=0, second=0, microsecond=0)

    def _iter_partition_months(
        self, start_month: datetime, end_month: datetime
    ) -> list[datetime]:
        """List inclusive months from normalized, ordered month starts."""
        months: list[datetime] = []
        current = start_month
        while current <= end_month:
            months.append(current)
            current = (current + relativedelta(months=1)).replace(day=1)
        return months

    def _along_track_partition_name(self, value: datetime) -> str:
        return f"along_track_{value.year}_{value.month:02d}"

    def create_indices(self):
        """Create all managed along-track and basin indices."""
        self.create_indexes(
            self.managed_indices.definitions_for_tables(
                "along_track", "basin", "basin_connections"
            )
        )

    def create_default_indices(self):
        """Create the default set of managed indices."""
        self.create_indexes(self.managed_indices.default_definitions())

    def create_eddy_indices(self):
        """Create all managed eddy indices."""
        self.create_indexes(self.managed_indices.definitions_for_tables("eddy"))

    def create_along_track_index_by_partition(
        self,
        logical_name: str,
        start_date: datetime,
        end_date: datetime,
    ) -> dict[str, list[str] | str]:
        """Create a managed index on existing monthly along-track partitions.

        The month range is inclusive. Missing partitions are reported, not created.
        Dates are normalized and validated before resource lookup or database access.

        :param logical_name: Logical name of the partitionable managed index.
        :param start_date: Date in the first month to index.
        :param end_date: Date in the last month to index.
        :returns: Index metadata and lists of created and missing partitions.
        :raises ValueError: If the index is unknown, is not partitionable, or the
            end month precedes the start month.
        """
        start_month = self._normalize_month_start(start_date)
        end_month = self._normalize_month_start(end_date)
        if end_month < start_month:
            raise ValueError("end_date must be greater than or equal to start_date")

        index_info = self.managed_indices.partitionable_along_track_index_definition(
            logical_name
        )
        sql_statement = self.load_sql_file(index_info["filepath"])
        existing_partitions = set(self.list_along_track_partitions())

        created_partitions = []
        missing_partitions = []

        for month in self._iter_partition_months(start_month, end_month):
            partition_name = self._along_track_partition_name(month)
            if partition_name not in existing_partitions:
                missing_partitions.append(partition_name)
                continue

            partition_index_name = (
                f"{index_info['base_index_name']}_{month.year}_{month.month:02d}"
            )
            partition_sql = PARTITIONED_ALONG_TRACK_INDEX_PATTERN.sub(
                (
                    f"CREATE INDEX IF NOT EXISTS {partition_index_name} "
                    f"ON public.{partition_name}"
                ),
                sql_statement,
                count=1,
            )
            self.logger.info(
                f"Starting index creation for {partition_index_name} on partition {partition_name}"
            )
            partition_statement = cast(LiteralString, partition_sql)
            partition_query = cast(sql.Composed, sql.SQL(partition_statement))
            self.execute_write_query(RawSpec(partition_query))
            self.logger.info(f"Executing {logical_name} for partition {partition_name}")
            created_partitions.append(partition_name)

        return {
            "logical_name": logical_name,
            "base_index_name": index_info["base_index_name"],
            "created_partitions": created_partitions,
            "missing_partitions": missing_partitions,
        }
