"""Tests for EnergyPipeline — meter reads, stage results, SLA, drop rates."""

import pytest
from energy_pipeline import (
    EnergyPipeline, EnergyCalculation, MeterRead, StageResult,
    PipelineSLAConfig, PipelineStage, StageStatus, IntervalType,
    MeterReadStatus
)


@pytest.fixture
def sla():
    return PipelineSLAConfig(max_duration_seconds=3600.0, min_completeness_pct=95.0, max_drop_rate_pct=5.0)


@pytest.fixture
def pipeline(sla):
    return EnergyPipeline(
        pipeline_id="ENE-001",
        source_system="SmartMeter-AWS-S3",
        interval_type=IntervalType.HALF_HOURLY,
        sla=sla,
    )


# --- MeterRead ---

class TestMeterRead:
    def test_actual_read_is_valid(self):
        r = MeterRead("M001", IntervalType.HALF_HOURLY, 1.5, MeterReadStatus.ACTUAL)
        assert r.is_valid() is True

    def test_estimated_read_is_valid(self):
        r = MeterRead("M001", IntervalType.HALF_HOURLY, 1.2, MeterReadStatus.ESTIMATED)
        assert r.is_valid() is True

    def test_missing_read_is_not_valid(self):
        r = MeterRead("M001", IntervalType.HALF_HOURLY, 0.0, MeterReadStatus.MISSING)
        assert r.is_valid() is False

    def test_substituted_read_is_not_valid(self):
        r = MeterRead("M001", IntervalType.HALF_HOURLY, 1.0, MeterReadStatus.SUBSTITUTED)
        assert r.is_valid() is False

    def test_is_estimated_true(self):
        r = MeterRead("M001", IntervalType.HALF_HOURLY, 1.1, MeterReadStatus.ESTIMATED)
        assert r.is_estimated() is True

    def test_is_estimated_false_for_actual(self):
        r = MeterRead("M001", IntervalType.HALF_HOURLY, 1.5, MeterReadStatus.ACTUAL)
        assert r.is_estimated() is False

    def test_settlement_period_stored(self):
        r = MeterRead("M001", IntervalType.HALF_HOURLY, 1.0, settlement_period=24)
        assert r.settlement_period == 24


# --- EnergyCalculation ---

class TestEnergyCalculation:
    def test_completeness_pct_full(self):
        calc = EnergyCalculation("M001", 48.0, 10.0, 38.0, 48, missing_intervals=0)
        assert calc.completeness_pct == 100.0

    def test_completeness_pct_partial(self):
        calc = EnergyCalculation("M001", 46.0, 10.0, 36.0, 48, missing_intervals=2)
        assert calc.completeness_pct == pytest.approx(95.83, abs=0.01)

    def test_no_data_gaps_within_threshold(self):
        calc = EnergyCalculation("M001", 47.0, 10.0, 37.0, 48, missing_intervals=1)
        assert calc.has_data_gaps(max_missing=2) is False

    def test_has_data_gaps_over_threshold(self):
        calc = EnergyCalculation("M001", 45.0, 10.0, 35.0, 48, missing_intervals=3)
        assert calc.has_data_gaps(max_missing=2) is True

    def test_completeness_zero_intervals(self):
        calc = EnergyCalculation("M001", 0.0, 0.0, 0.0, 0)
        assert calc.completeness_pct == 0.0


# --- StageResult ---

class TestStageResult:
    def test_records_dropped(self):
        r = StageResult(PipelineStage.VALIDATE, StageStatus.SUCCESS, records_in=1000, records_out=980)
        assert r.records_dropped == 20

    def test_drop_rate_pct(self):
        r = StageResult(PipelineStage.VALIDATE, StageStatus.SUCCESS, records_in=1000, records_out=950)
        assert r.drop_rate_pct() == pytest.approx(5.0, abs=0.01)

    def test_drop_rate_zero_records_in(self):
        r = StageResult(PipelineStage.INGEST, StageStatus.SUCCESS, records_in=0, records_out=0)
        assert r.drop_rate_pct() == 0.0

    def test_records_dropped_no_loss(self):
        r = StageResult(PipelineStage.TRANSFORM, StageStatus.SUCCESS, records_in=500, records_out=500)
        assert r.records_dropped == 0


# --- EnergyPipeline ---

class TestEnergyPipeline:
    def test_add_stage_updates_duration(self, pipeline):
        r = StageResult(PipelineStage.INGEST, StageStatus.SUCCESS, duration_seconds=120.0)
        pipeline.add_stage(r)
        assert pipeline.total_duration_seconds == 120.0

    def test_within_sla_true(self, pipeline):
        r = StageResult(PipelineStage.INGEST, StageStatus.SUCCESS, duration_seconds=1800.0)
        pipeline.add_stage(r)
        assert pipeline.is_within_sla() is True

    def test_outside_sla(self, pipeline):
        r = StageResult(PipelineStage.INGEST, StageStatus.SUCCESS, duration_seconds=4000.0)
        pipeline.add_stage(r)
        assert pipeline.is_within_sla() is False

    def test_overall_status_success(self, pipeline):
        for stage in [PipelineStage.INGEST, PipelineStage.VALIDATE, PipelineStage.PUBLISH]:
            pipeline.add_stage(StageResult(stage, StageStatus.SUCCESS))
        assert pipeline.overall_status() == StageStatus.SUCCESS

    def test_overall_status_failed(self, pipeline):
        pipeline.add_stage(StageResult(PipelineStage.INGEST, StageStatus.SUCCESS))
        pipeline.add_stage(StageResult(PipelineStage.VALIDATE, StageStatus.FAILED))
        assert pipeline.overall_status() == StageStatus.FAILED

    def test_has_failed_stage(self, pipeline):
        pipeline.add_stage(StageResult(PipelineStage.TRANSFORM, StageStatus.FAILED))
        assert pipeline.has_failed_stage() is True

    def test_no_failed_stage(self, pipeline):
        pipeline.add_stage(StageResult(PipelineStage.INGEST, StageStatus.SUCCESS))
        assert pipeline.has_failed_stage() is False

    def test_total_records_in_from_ingest(self, pipeline):
        pipeline.add_stage(StageResult(PipelineStage.INGEST, StageStatus.SUCCESS, records_in=1_000_000))
        assert pipeline.total_records_in() == 1_000_000

    def test_total_records_out_from_publish(self, pipeline):
        pipeline.add_stage(StageResult(PipelineStage.INGEST, StageStatus.SUCCESS, records_in=1000, records_out=1000))
        pipeline.add_stage(StageResult(PipelineStage.PUBLISH, StageStatus.SUCCESS, records_in=1000, records_out=990))
        assert pipeline.total_records_out() == 990

    def test_end_to_end_drop_rate(self, pipeline):
        pipeline.add_stage(StageResult(PipelineStage.INGEST, StageStatus.SUCCESS, records_in=1000, records_out=1000))
        pipeline.add_stage(StageResult(PipelineStage.PUBLISH, StageStatus.SUCCESS, records_in=1000, records_out=950))
        assert pipeline.end_to_end_drop_rate_pct() == pytest.approx(5.0, abs=0.01)

    def test_end_to_end_drop_rate_no_ingest(self, pipeline):
        assert pipeline.end_to_end_drop_rate_pct() == 0.0

    def test_failed_stages_list(self, pipeline):
        pipeline.add_stage(StageResult(PipelineStage.INGEST, StageStatus.SUCCESS))
        pipeline.add_stage(StageResult(PipelineStage.VALIDATE, StageStatus.FAILED))
        pipeline.add_stage(StageResult(PipelineStage.TRANSFORM, StageStatus.FAILED))
        assert len(pipeline.failed_stages()) == 2

    def test_stage_summary_structure(self, pipeline):
        pipeline.add_stage(StageResult(PipelineStage.INGEST, StageStatus.SUCCESS, records_in=100, records_out=100))
        summary = pipeline.stage_summary()
        assert "pipeline_id" in summary
        assert "overall_status" in summary
        assert "within_sla" in summary
        assert "end_to_end_drop_rate_pct" in summary

    def test_overall_status_pending_when_empty(self, pipeline):
        assert pipeline.overall_status() == StageStatus.PENDING
