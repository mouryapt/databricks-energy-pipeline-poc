"""
Power BI Dataset Builder — models preparation of Databricks SQL Warehouse datasets
for Power BI consumption: schema definition, aggregation layer management,
refresh scheduling, and dataset health monitoring.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class AggregationType(Enum):
    SUM = "SUM"
    AVG = "AVG"
    COUNT = "COUNT"
    MAX = "MAX"
    MIN = "MIN"
    DISTINCT_COUNT = "DISTINCT_COUNT"


class ColumnRole(Enum):
    DIMENSION = "DIMENSION"     # Used in GROUP BY / slicers
    MEASURE = "MEASURE"         # Numeric aggregation target
    DATE_KEY = "DATE_KEY"       # Date/time axis
    FOREIGN_KEY = "FOREIGN_KEY" # Relationship join column


class RefreshMode(Enum):
    FULL = "FULL"               # Complete table refresh
    INCREMENTAL = "INCREMENTAL" # Append/merge new records only
    SCHEDULED = "SCHEDULED"     # Time-triggered full refresh


class DatasetStatus(Enum):
    DRAFT = "DRAFT"
    PUBLISHED = "PUBLISHED"
    DEPRECATED = "DEPRECATED"
    ERROR = "ERROR"


@dataclass
class DatasetColumn:
    column_name: str
    data_type: str
    role: ColumnRole
    aggregation: Optional[AggregationType] = None
    is_nullable: bool = True
    description: str = ""

    def is_measure(self) -> bool:
        return self.role == ColumnRole.MEASURE

    def is_dimension(self) -> bool:
        return self.role == ColumnRole.DIMENSION


@dataclass
class RefreshSchedule:
    mode: RefreshMode
    interval_minutes: int       # How often to refresh
    lookback_days: int = 1      # For incremental: how far back to check

    def refreshes_per_day(self) -> int:
        if self.interval_minutes <= 0:
            return 0
        return 1440 // self.interval_minutes

    def is_near_realtime(self) -> bool:
        return self.interval_minutes <= 15


@dataclass
class PowerBIDataset:
    dataset_name: str
    source_table: str           # Databricks Delta table or SQL view
    columns: list[DatasetColumn] = field(default_factory=list)
    refresh_schedule: Optional[RefreshSchedule] = None
    status: DatasetStatus = DatasetStatus.DRAFT
    row_count: int = 0
    last_refresh_duration_seconds: float = 0.0
    tags: list[str] = field(default_factory=list)

    def add_column(self, column: DatasetColumn) -> None:
        self.columns.append(column)

    def measures(self) -> list[DatasetColumn]:
        return [c for c in self.columns if c.is_measure()]

    def dimensions(self) -> list[DatasetColumn]:
        return [c for c in self.columns if c.is_dimension()]

    def date_keys(self) -> list[DatasetColumn]:
        return [c for c in self.columns if c.role == ColumnRole.DATE_KEY]

    def has_date_dimension(self) -> bool:
        return len(self.date_keys()) > 0

    def is_published(self) -> bool:
        return self.status == DatasetStatus.PUBLISHED

    def measure_count(self) -> int:
        return len(self.measures())

    def is_slow_refresh(self, threshold_seconds: float = 30.0) -> bool:
        return self.last_refresh_duration_seconds > threshold_seconds

    def refresh_frequency_label(self) -> str:
        if not self.refresh_schedule:
            return "No schedule"
        mins = self.refresh_schedule.interval_minutes
        if mins < 60:
            return f"Every {mins} minutes"
        hours = mins // 60
        return f"Every {hours} hour(s)"


class PowerBIDatasetBuilder:
    def __init__(self):
        self._datasets: dict[str, PowerBIDataset] = {}

    def register(self, dataset: PowerBIDataset) -> None:
        self._datasets[dataset.dataset_name] = dataset

    def get(self, dataset_name: str) -> Optional[PowerBIDataset]:
        return self._datasets.get(dataset_name)

    def all_datasets(self) -> list[PowerBIDataset]:
        return list(self._datasets.values())

    def published_datasets(self) -> list[PowerBIDataset]:
        return [d for d in self._datasets.values() if d.is_published()]

    def near_realtime_datasets(self) -> list[PowerBIDataset]:
        return [
            d for d in self._datasets.values()
            if d.refresh_schedule and d.refresh_schedule.is_near_realtime()
        ]

    def slow_refresh_datasets(self, threshold_seconds: float = 30.0) -> list[PowerBIDataset]:
        return [d for d in self._datasets.values() if d.is_slow_refresh(threshold_seconds)]

    def datasets_without_date_dimension(self) -> list[PowerBIDataset]:
        return [d for d in self._datasets.values() if not d.has_date_dimension()]

    def datasets_by_tag(self, tag: str) -> list[PowerBIDataset]:
        return [d for d in self._datasets.values() if tag in d.tags]

    def total_measures(self) -> int:
        return sum(d.measure_count() for d in self._datasets.values())

    def publish_dataset(self, dataset_name: str) -> bool:
        dataset = self._datasets.get(dataset_name)
        if dataset is None:
            return False
        dataset.status = DatasetStatus.PUBLISHED
        return True

    def deprecate_dataset(self, dataset_name: str) -> bool:
        dataset = self._datasets.get(dataset_name)
        if dataset is None or dataset.status != DatasetStatus.PUBLISHED:
            return False
        dataset.status = DatasetStatus.DEPRECATED
        return True

    def health_summary(self) -> dict:
        all_ds = self.all_datasets()
        return {
            "total_datasets": len(all_ds),
            "published": len(self.published_datasets()),
            "near_realtime": len(self.near_realtime_datasets()),
            "slow_refresh": len(self.slow_refresh_datasets()),
            "missing_date_dimension": len(self.datasets_without_date_dimension()),
            "total_measures": self.total_measures(),
        }
