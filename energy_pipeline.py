"""
Energy Pipeline — models Databricks/AWS energy interval data processing:
ingestion from S3 landing zones, operational data transformations, SLA monitoring,
and complex energy calculation pipelines.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class PipelineStage(Enum):
    INGEST = "INGEST"             # S3 landing zone ingestion
    VALIDATE = "VALIDATE"         # Data quality validation
    TRANSFORM = "TRANSFORM"       # Spark transformations
    AGGREGATE = "AGGREGATE"       # Energy calculations / aggregation
    PUBLISH = "PUBLISH"           # Write to Delta Lake / Power BI layer


class StageStatus(Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class IntervalType(Enum):
    HALF_HOURLY = "HALF_HOURLY"    # 48 intervals/day — settlement standard
    HOURLY = "HOURLY"              # 24 intervals/day
    DAILY = "DAILY"                # Daily totals


class MeterReadStatus(Enum):
    ACTUAL = "ACTUAL"              # Valid meter read
    ESTIMATED = "ESTIMATED"        # Gap-filled estimated value
    SUBSTITUTED = "SUBSTITUTED"   # Manually substituted
    MISSING = "MISSING"           # No read available


@dataclass
class MeterRead:
    meter_id: str
    interval_type: IntervalType
    value_kwh: float
    status: MeterReadStatus = MeterReadStatus.ACTUAL
    settlement_period: Optional[int] = None   # 1-48 for half-hourly

    def is_valid(self) -> bool:
        return self.status in (MeterReadStatus.ACTUAL, MeterReadStatus.ESTIMATED)

    def is_estimated(self) -> bool:
        return self.status == MeterReadStatus.ESTIMATED


@dataclass
class EnergyCalculation:
    meter_id: str
    total_kwh: float
    peak_kwh: float       # Peak-period consumption
    off_peak_kwh: float   # Off-peak consumption
    interval_count: int
    missing_intervals: int = 0

    @property
    def completeness_pct(self) -> float:
        if self.interval_count == 0:
            return 0.0
        return round((self.interval_count - self.missing_intervals) / self.interval_count * 100, 2)

    def has_data_gaps(self, max_missing: int = 2) -> bool:
        return self.missing_intervals > max_missing


@dataclass
class StageResult:
    stage: PipelineStage
    status: StageStatus
    records_in: int = 0
    records_out: int = 0
    error_message: str = ""
    duration_seconds: float = 0.0

    @property
    def records_dropped(self) -> int:
        return max(0, self.records_in - self.records_out)

    def drop_rate_pct(self) -> float:
        if self.records_in == 0:
            return 0.0
        return round(self.records_dropped / self.records_in * 100, 2)


@dataclass
class PipelineSLAConfig:
    max_duration_seconds: float
    min_completeness_pct: float = 95.0
    max_drop_rate_pct: float = 5.0


@dataclass
class EnergyPipeline:
    pipeline_id: str
    source_system: str
    interval_type: IntervalType
    sla: PipelineSLAConfig
    stages: list[StageResult] = field(default_factory=list)
    total_duration_seconds: float = 0.0

    def add_stage(self, result: StageResult) -> None:
        self.stages.append(result)
        self.total_duration_seconds += result.duration_seconds

    def is_within_sla(self) -> bool:
        return self.total_duration_seconds <= self.sla.max_duration_seconds

    def has_failed_stage(self) -> bool:
        return any(s.status == StageStatus.FAILED for s in self.stages)

    def overall_status(self) -> StageStatus:
        if not self.stages:
            return StageStatus.PENDING
        if self.has_failed_stage():
            return StageStatus.FAILED
        if any(s.status == StageStatus.RUNNING for s in self.stages):
            return StageStatus.RUNNING
        if all(s.status == StageStatus.SUCCESS for s in self.stages):
            return StageStatus.SUCCESS
        return StageStatus.PENDING

    def total_records_in(self) -> int:
        ingest = next((s for s in self.stages if s.stage == PipelineStage.INGEST), None)
        return ingest.records_in if ingest else 0

    def total_records_out(self) -> int:
        publish = next((s for s in self.stages if s.stage == PipelineStage.PUBLISH), None)
        if publish:
            return publish.records_out
        last = self.stages[-1] if self.stages else None
        return last.records_out if last else 0

    def end_to_end_drop_rate_pct(self) -> float:
        records_in = self.total_records_in()
        if records_in == 0:
            return 0.0
        dropped = records_in - self.total_records_out()
        return round(max(0, dropped) / records_in * 100, 2)

    def failed_stages(self) -> list[StageResult]:
        return [s for s in self.stages if s.status == StageStatus.FAILED]

    def stage_summary(self) -> dict:
        return {
            "pipeline_id": self.pipeline_id,
            "source_system": self.source_system,
            "overall_status": self.overall_status().value,
            "within_sla": self.is_within_sla(),
            "total_duration_seconds": round(self.total_duration_seconds, 2),
            "stages_completed": len([s for s in self.stages if s.status == StageStatus.SUCCESS]),
            "stages_failed": len(self.failed_stages()),
            "end_to_end_drop_rate_pct": self.end_to_end_drop_rate_pct(),
        }
