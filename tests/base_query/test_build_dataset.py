from contextlib import nullcontext
from datetime import datetime
from typing import Any, Mapping
from unittest.mock import Mock, patch

import pytest

from OceanDB.config import Config
from OceanDB.data_access.base_query import BaseReadQuery
from OceanDB.ocean_data.ocean_data import ColumnField
from OceanDB.query_spec import QuerySpec
from tests.database.fixtures import *

pytestmark = pytest.mark.unit


def test_build_dataset_skips_missing_fields(config):
    base_query = BaseReadQuery(config=config)
    schema = {
        "x": ColumnField(
            export_name="x_value",
            postgres_table_name="dummy",
            postgres_column_name="x_value",
            python_type=float,
        ),
        "y": ColumnField(
            export_name="y_value",
            postgres_table_name="dummy",
            postgres_column_name="y_value",
            python_type=float,
        ),
    }

    rows: list[Mapping[str, Any]] = [
        {"x_value": 1.0},
        {"x_value": 2.0},
    ]

    result = base_query._build_dataset(
        schema=schema,
        rows=rows,
    )

    assert "x" in result
    assert "y" not in result
    assert result.row_count == 2
    assert list(result["x"]) == [1.0, 2.0]


def test_build_dataset_uses_export_name_for_lookup(config):
    base_query = BaseReadQuery(config=config)
    schema = {
        "observed_at": ColumnField(
            export_name="db_time",
            postgres_table_name="dummy",
            postgres_column_name="db_time",
            python_type=datetime,
        )
    }

    rows: list[Mapping[str, Any]] = [
        {"db_time": datetime(2020, 1, 1, 12, 0)},
        {"db_time": datetime(2020, 1, 2, 12, 0)},
    ]

    result = base_query._build_dataset(
        schema=schema,
        rows=rows,
    )

    assert "observed_at" in result
    assert list(result["observed_at"]) == [
        datetime(2020, 1, 1, 12, 0),
        datetime(2020, 1, 2, 12, 0),
    ]


def test_build_dataset_parses_datetime_values(config):
    base_query = BaseReadQuery(config=config)
    schema = {
        "when": ColumnField(
            export_name="when",
            postgres_table_name="dummy",
            postgres_column_name="when",
            python_type=datetime,
        )
    }

    rows: list[Mapping[str, Any]] = [
        {"when": datetime(2013, 1, 1, 0, 0)},
        {"when": datetime(2013, 1, 2, 0, 0)},
    ]

    result = base_query._build_dataset(
        schema=schema,
        rows=rows,
    )

    assert "when" in result
    assert list(result["when"]) == [
        datetime(2013, 1, 1, 0, 0),
        datetime(2013, 1, 2, 0, 0),
    ]


def test_build_dataset_row_count_matches_returned_columns(config):
    base_query = BaseReadQuery(config=config)
    schema = {
        "x": ColumnField(
            export_name="x_value",
            postgres_table_name="dummy",
            postgres_column_name="x_value",
            python_type=float,
        ),
        "y": ColumnField(
            export_name="y_value",
            postgres_table_name="dummy",
            postgres_column_name="y_value",
            python_type=float,
        ),
    }

    rows: list[Mapping[str, Any]] = [
        {"x_value": 1.0, "y_value": 10.0},
        {"x_value": 2.0, "y_value": 20.0},
        {"x_value": 3.0, "y_value": 30.0},
    ]

    result = base_query._build_dataset(
        schema=schema,
        rows=rows,
    )

    assert result.row_count == 3
    assert len(result) == 2
    assert len(result["x"]) == result.row_count
    assert len(result["y"]) == result.row_count


@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
def test_empty_results_skip_dataset_construction(config: Config, batch: bool) -> None:
    base_query = BaseReadQuery(config=config)
    cursor = Mock()
    cursor.fetchall.return_value = []
    cursor.nextset.return_value = None
    query_spec = QuerySpec[str]("SELECT 1 WHERE FALSE", {})

    with (
        patch.object(base_query, "cursor", return_value=nullcontext(cursor)),
        patch.object(base_query, "_build_dataset") as build_dataset,
    ):
        if batch:
            assert list(
                base_query.execute_batch_read_query(
                    query_spec, fields=[], params_batch=[{}]
                )
            ) == [None]
        else:
            assert (
                base_query.execute_read_query(query_spec, fields=[], params={}) is None
            )
        cursor.fetchall.assert_called_once()
        build_dataset.assert_not_called()
