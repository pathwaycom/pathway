# Copyright © 2026 Pathway

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import pandas as pd

from pathway.internals import api
from pathway.internals.schema import Schema, schema_from_pandas


@dataclass(frozen=True)
class DataSourceOptions:
    commit_duration_ms: int | None = None
    unsafe_trusted_ids: bool | None = False
    unique_name: str | None = None
    synchronization_group: api.ConnectorGroupDescriptor | None = None
    max_backlog_size: int | None = None

    def set_synchronization_group(self, group: api.ConnectorGroupDescriptor | None):
        if self.synchronization_group is None:
            object.__setattr__(self, "synchronization_group", group)
        else:
            raise ValueError("synchronization_group can only be set once")


@dataclass(frozen=True, kw_only=True)
class DataSource(ABC):
    schema: type[Schema]
    data_source_options: DataSourceOptions = DataSourceOptions()

    @property
    def connector_properties(self) -> api.ConnectorProperties:
        columns: list[api.ColumnProperties] = []
        for column in self.schema.columns().values():
            columns.append(
                api.ColumnProperties(
                    dtype=column.dtype.to_engine(),
                    append_only=self.is_append_only(),
                )
            )

        return api.ConnectorProperties(
            commit_duration_ms=self.data_source_options.commit_duration_ms,
            unsafe_trusted_ids=self.data_source_options.unsafe_trusted_ids,
            column_properties=columns,
            unique_name=self.data_source_options.unique_name,
            synchronization_group=self.data_source_options.synchronization_group,
            max_backlog_size=self.data_source_options.max_backlog_size,
        )

    def get_effective_schema(self) -> type[Schema]:
        if self.is_append_only():
            return self.schema.update_properties(append_only=True)
        return self.schema

    @abstractmethod
    def is_bounded(self) -> bool: ...

    @abstractmethod
    def is_append_only(self) -> bool: ...

    @property
    def name(self) -> str:
        return type(self).__qualname__.lower().removesuffix("datasource")


class StaticDataSource(DataSource, ABC):
    data: Any

    def is_bounded(self) -> bool:
        return True


@dataclass(frozen=True)
class PandasDataSource(StaticDataSource):
    data: pd.DataFrame

    def is_append_only(self) -> bool:
        return api.DIFF_PSEUDOCOLUMN not in self.data.columns or all(
            self.data[api.DIFF_PSEUDOCOLUMN] == 1
        )


@dataclass(frozen=True)
class GenericDataSource(DataSource):
    datastorage: api.DataStorage
    dataformat: api.DataFormat
    datasource_name: str
    append_only: bool = False

    def __post_init__(self):
        # Time advances either on the auto-commit timer or when the reader
        # reports that its source is exhausted. Queue readers never report
        # that in streaming mode, so without a timer nothing would ever be
        # committed and the pipeline would run forever without emitting a row.
        if (
            self.data_source_options.commit_duration_ms is None
            and self.datastorage.mode == api.ConnectorMode.STREAMING
            and not self.datastorage.emits_source_completion()
        ):
            raise ValueError(
                f"autocommit_duration_ms=None is not supported by the "
                f"{self.datasource_name} connector in the streaming mode: the source "
                "never signals completion, so no commit would ever happen and the "
                "pipeline would never emit any rows. Set autocommit_duration_ms to a "
                "positive number of milliseconds."
            )
        if not self.datastorage.reads_datetime_formats(self.dataformat):
            for name, column in self.schema.columns().items():
                if column.format is not None:
                    raise ValueError(
                        f"column `{name}` has a date-time format, but the "
                        f"{self.datasource_name} connector does not read date-time "
                        "values from strings, so the format would not be used. "
                        "Remove `format` from the column definition."
                    )

    def is_bounded(self) -> bool:
        return self.datastorage.mode == api.ConnectorMode.STATIC

    def is_append_only(self) -> bool:
        return self.append_only

    @property
    def name(self) -> str:
        return self.datasource_name


@dataclass(frozen=True)
class EmptyDataSource(DataSource):
    def is_bounded(self) -> bool:
        return True

    def is_append_only(self) -> bool:
        return True


@dataclass(frozen=True)
class ImportDataSource(DataSource):
    callback: Callable[[api.Scope], api.ExportedTable]

    def is_bounded(self) -> bool:
        return False

    def is_append_only(self) -> bool:
        return False


def debug_datasource(debug_data) -> StaticDataSource | None:
    if debug_data is None:
        return None
    elif isinstance(debug_data, pd.DataFrame):
        return PandasDataSource(
            data=debug_data.copy(), schema=schema_from_pandas(debug_data)
        )
    else:
        raise TypeError("not supported type of debug data")


@dataclass(frozen=True)
class ErrorLogDataSource(DataSource):
    def is_bounded(self) -> bool:
        return False

    def is_append_only(self) -> bool:
        return True
