from datetime import datetime
from unittest.mock import patch

import pytest

from OceanDB.config import Config
from OceanDB.managed_index_initializer import ManagedIndexInitializer

pytestmark = pytest.mark.unit


def test_reversed_months_fail_before_resource_lookup_or_partition_discovery() -> None:
    initializer = ManagedIndexInitializer(config=Config.model_construct())
    with (
        patch.object(
            initializer.managed_indices, "partitionable_along_track_index_definition"
        ) as lookup,
        patch.object(initializer, "load_sql_file") as load_sql,
        patch.object(
            initializer, "list_along_track_partitions", return_value=[]
        ) as partitions,
        patch.object(initializer, "execute_write_query") as write,
    ):
        with pytest.raises(
            ValueError, match="end_date must be greater than or equal to start_date"
        ):
            initializer.create_along_track_index_by_partition(
                "along_track_point_idx", datetime(2024, 2, 1), datetime(2024, 1, 31)
            )
        lookup.assert_not_called()
        load_sql.assert_not_called()
        partitions.assert_not_called()
        write.assert_not_called()


@pytest.mark.parametrize(
    "start_date, end_date, expected_partitions",
    [
        pytest.param(
            datetime(2024, 1, 31, 23, 59, 59, 999999),
            datetime(2024, 1, 1),
            ["along_track_2024_01"],
            id="same-month-reversed-days",
        ),
        pytest.param(
            datetime(2023, 12, 31),
            datetime(2024, 2, 1),
            ["along_track_2023_12", "along_track_2024_01", "along_track_2024_02"],
            id="inclusive-year-rollover",
        ),
    ],
)
def test_partition_ranges_use_inclusive_normalized_months(
    start_date: datetime, end_date: datetime, expected_partitions: list[str]
) -> None:
    initializer = ManagedIndexInitializer(config=Config.model_construct())
    logical_name = "along_track_point_idx"
    index_info = initializer.managed_indices.partitionable_along_track_index_definition(
        logical_name
    )
    # shortcut: catalog has no filepath; remove override when metadata supplies it.
    index_info["filepath"] = "indices/along_track/create_along_track_index_point.sql"
    with (
        patch.object(
            initializer.managed_indices,
            "partitionable_along_track_index_definition",
            return_value=index_info,
        ),
        patch.object(initializer, "list_along_track_partitions", return_value=[]),
        patch.object(initializer, "execute_write_query") as write,
    ):
        result = initializer.create_along_track_index_by_partition(
            logical_name, start_date, end_date
        )
        assert result["created_partitions"] == []
        assert result["missing_partitions"] == expected_partitions
        write.assert_not_called()
