"""Tests for PowerBIDatasetBuilder — dataset schema, refresh scheduling, health monitoring."""

import pytest
from powerbi_dataset_builder import (
    PowerBIDatasetBuilder, PowerBIDataset, DatasetColumn, RefreshSchedule,
    AggregationType, ColumnRole, RefreshMode, DatasetStatus
)


@pytest.fixture
def energy_dataset():
    ds = PowerBIDataset(
        dataset_name="HalfHourly_Energy_Summary",
        source_table="gold.hh_energy_summary",
        status=DatasetStatus.PUBLISHED,
        row_count=1_440_000,
        last_refresh_duration_seconds=18.0,
        tags=["energy", "settlement"],
    )
    ds.add_column(DatasetColumn("settlement_date", "DATE", ColumnRole.DATE_KEY))
    ds.add_column(DatasetColumn("meter_id", "STRING", ColumnRole.DIMENSION))
    ds.add_column(DatasetColumn("site_name", "STRING", ColumnRole.DIMENSION))
    ds.add_column(DatasetColumn("total_kwh", "DOUBLE", ColumnRole.MEASURE, AggregationType.SUM))
    ds.add_column(DatasetColumn("peak_kwh", "DOUBLE", ColumnRole.MEASURE, AggregationType.SUM))
    ds.refresh_schedule = RefreshSchedule(RefreshMode.INCREMENTAL, interval_minutes=15, lookback_days=1)
    return ds


@pytest.fixture
def builder(energy_dataset):
    b = PowerBIDatasetBuilder()
    b.register(energy_dataset)
    return b


# --- DatasetColumn ---

class TestDatasetColumn:
    def test_is_measure(self):
        col = DatasetColumn("total_kwh", "DOUBLE", ColumnRole.MEASURE, AggregationType.SUM)
        assert col.is_measure() is True
        assert col.is_dimension() is False

    def test_is_dimension(self):
        col = DatasetColumn("site_name", "STRING", ColumnRole.DIMENSION)
        assert col.is_dimension() is True
        assert col.is_measure() is False

    def test_date_key_not_measure_not_dimension(self):
        col = DatasetColumn("settlement_date", "DATE", ColumnRole.DATE_KEY)
        assert col.is_measure() is False
        assert col.is_dimension() is False


# --- RefreshSchedule ---

class TestRefreshSchedule:
    def test_refreshes_per_day_15min(self):
        rs = RefreshSchedule(RefreshMode.INCREMENTAL, interval_minutes=15)
        assert rs.refreshes_per_day() == 96

    def test_refreshes_per_day_hourly(self):
        rs = RefreshSchedule(RefreshMode.FULL, interval_minutes=60)
        assert rs.refreshes_per_day() == 24

    def test_is_near_realtime_true(self):
        rs = RefreshSchedule(RefreshMode.INCREMENTAL, interval_minutes=10)
        assert rs.is_near_realtime() is True

    def test_is_near_realtime_false(self):
        rs = RefreshSchedule(RefreshMode.SCHEDULED, interval_minutes=60)
        assert rs.is_near_realtime() is False

    def test_refreshes_per_day_zero_interval(self):
        rs = RefreshSchedule(RefreshMode.FULL, interval_minutes=0)
        assert rs.refreshes_per_day() == 0


# --- PowerBIDataset ---

class TestPowerBIDataset:
    def test_measures(self, energy_dataset):
        assert len(energy_dataset.measures()) == 2

    def test_dimensions(self, energy_dataset):
        assert len(energy_dataset.dimensions()) == 2

    def test_date_keys(self, energy_dataset):
        assert len(energy_dataset.date_keys()) == 1

    def test_has_date_dimension_true(self, energy_dataset):
        assert energy_dataset.has_date_dimension() is True

    def test_has_date_dimension_false(self):
        ds = PowerBIDataset("NoDate", "schema.table")
        ds.add_column(DatasetColumn("amount", "DOUBLE", ColumnRole.MEASURE, AggregationType.SUM))
        assert ds.has_date_dimension() is False

    def test_is_published(self, energy_dataset):
        assert energy_dataset.is_published() is True

    def test_is_not_published_draft(self):
        ds = PowerBIDataset("Draft_DS", "schema.table", status=DatasetStatus.DRAFT)
        assert ds.is_published() is False

    def test_measure_count(self, energy_dataset):
        assert energy_dataset.measure_count() == 2

    def test_is_slow_refresh_false(self, energy_dataset):
        assert energy_dataset.is_slow_refresh(threshold_seconds=30.0) is False

    def test_is_slow_refresh_true(self, energy_dataset):
        energy_dataset.last_refresh_duration_seconds = 45.0
        assert energy_dataset.is_slow_refresh(threshold_seconds=30.0) is True

    def test_refresh_frequency_label_near_realtime(self, energy_dataset):
        label = energy_dataset.refresh_frequency_label()
        assert "15 minutes" in label

    def test_refresh_frequency_label_no_schedule(self):
        ds = PowerBIDataset("NoSched", "schema.table")
        assert ds.refresh_frequency_label() == "No schedule"

    def test_refresh_frequency_label_hourly(self):
        ds = PowerBIDataset("Hourly", "schema.table")
        ds.refresh_schedule = RefreshSchedule(RefreshMode.FULL, interval_minutes=60)
        assert "1 hour" in ds.refresh_frequency_label()


# --- PowerBIDatasetBuilder ---

class TestPowerBIDatasetBuilder:
    def test_get_registered_dataset(self, builder, energy_dataset):
        result = builder.get("HalfHourly_Energy_Summary")
        assert result is energy_dataset

    def test_get_nonexistent_returns_none(self, builder):
        assert builder.get("nonexistent") is None

    def test_published_datasets(self, builder):
        assert len(builder.published_datasets()) == 1

    def test_near_realtime_datasets(self, builder):
        assert len(builder.near_realtime_datasets()) == 1

    def test_slow_refresh_empty(self, builder):
        assert len(builder.slow_refresh_datasets(threshold_seconds=30.0)) == 0

    def test_slow_refresh_detected(self, builder, energy_dataset):
        energy_dataset.last_refresh_duration_seconds = 60.0
        assert len(builder.slow_refresh_datasets(threshold_seconds=30.0)) == 1

    def test_datasets_without_date_dimension_empty(self, builder):
        assert len(builder.datasets_without_date_dimension()) == 0

    def test_datasets_without_date_dimension_detected(self, builder):
        ds_no_date = PowerBIDataset("NoDates", "schema.table", status=DatasetStatus.PUBLISHED)
        ds_no_date.add_column(DatasetColumn("amount", "DOUBLE", ColumnRole.MEASURE))
        builder.register(ds_no_date)
        assert len(builder.datasets_without_date_dimension()) == 1

    def test_datasets_by_tag(self, builder):
        result = builder.datasets_by_tag("energy")
        assert len(result) == 1

    def test_total_measures(self, builder):
        assert builder.total_measures() == 2

    def test_publish_dataset(self, builder):
        ds = PowerBIDataset("New_DS", "schema.table", status=DatasetStatus.DRAFT)
        builder.register(ds)
        assert builder.publish_dataset("New_DS") is True
        assert builder.get("New_DS").status == DatasetStatus.PUBLISHED

    def test_publish_nonexistent_returns_false(self, builder):
        assert builder.publish_dataset("ghost") is False

    def test_deprecate_published_dataset(self, builder):
        assert builder.deprecate_dataset("HalfHourly_Energy_Summary") is True
        assert builder.get("HalfHourly_Energy_Summary").status == DatasetStatus.DEPRECATED

    def test_deprecate_draft_dataset_fails(self, builder):
        ds = PowerBIDataset("Draft_DS", "schema.table", status=DatasetStatus.DRAFT)
        builder.register(ds)
        assert builder.deprecate_dataset("Draft_DS") is False

    def test_health_summary_structure(self, builder):
        summary = builder.health_summary()
        assert "total_datasets" in summary
        assert "published" in summary
        assert "near_realtime" in summary
        assert "slow_refresh" in summary
        assert "total_measures" in summary
