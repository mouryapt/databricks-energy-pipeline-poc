"""Tests for MigrationPlanner — legacy SQL object inventory, batching, complexity scoring."""

import pytest
from migration_planner import (
    MigrationPlanner, MigrationBatch, LegacyObject,
    ObjectType, ComplexityTier, MigrationStatus, MigrationTarget
)


@pytest.fixture
def planner():
    p = MigrationPlanner("Energy-Migration-2024")
    p.register(LegacyObject("usp_HalfHourlyAgg", ObjectType.STORED_PROCEDURE, 120, ComplexityTier.HIGH,
                             downstream_consumers=["rpt_Settlement"], estimated_days=3.0))
    p.register(LegacyObject("vw_MeterReads", ObjectType.VIEW, 45, ComplexityTier.LOW,
                             dependencies=["usp_HalfHourlyAgg"], estimated_days=0.5))
    p.register(LegacyObject("usp_DailyTotals", ObjectType.STORED_PROCEDURE, 80, ComplexityTier.MEDIUM,
                             estimated_days=1.5))
    return p


# --- LegacyObject ---

class TestLegacyObject:
    def test_has_downstream_true(self):
        obj = LegacyObject("proc_A", ObjectType.STORED_PROCEDURE, 100, ComplexityTier.HIGH,
                           downstream_consumers=["report_X"])
        assert obj.has_downstream() is True

    def test_has_downstream_false(self):
        obj = LegacyObject("proc_B", ObjectType.STORED_PROCEDURE, 50, ComplexityTier.LOW)
        assert obj.has_downstream() is False

    def test_is_blocker_with_consumers(self):
        obj = LegacyObject("proc_A", ObjectType.STORED_PROCEDURE, 100, ComplexityTier.HIGH,
                           downstream_consumers=["x", "y"])
        assert obj.is_blocker() is True

    def test_is_blocker_no_consumers(self):
        obj = LegacyObject("proc_B", ObjectType.STORED_PROCEDURE, 50, ComplexityTier.LOW)
        assert obj.is_blocker() is False

    def test_dependency_count(self):
        obj = LegacyObject("vw_A", ObjectType.VIEW, 30, ComplexityTier.LOW,
                           dependencies=["proc_A", "proc_B"])
        assert obj.dependency_count() == 2

    def test_complexity_score_low(self):
        obj = LegacyObject("vw_Simple", ObjectType.VIEW, 10, ComplexityTier.LOW)
        assert obj.complexity_score() == 1

    def test_complexity_score_high_with_deps_and_consumers(self):
        obj = LegacyObject("proc_Complex", ObjectType.STORED_PROCEDURE, 300, ComplexityTier.HIGH,
                           downstream_consumers=["a", "b"], dependencies=["x", "y", "z", "w"])
        # HIGH(5) + min(4,3) deps_bonus(3) + min(2,2) consumer_bonus(2) = 10
        assert obj.complexity_score() == 10

    def test_complexity_score_medium(self):
        obj = LegacyObject("proc_Med", ObjectType.STORED_PROCEDURE, 80, ComplexityTier.MEDIUM)
        assert obj.complexity_score() == 3


# --- MigrationBatch ---

class TestMigrationBatch:
    def test_total_estimated_days(self):
        batch = MigrationBatch(1)
        batch.add_object(LegacyObject("a", ObjectType.VIEW, 10, ComplexityTier.LOW, estimated_days=1.0))
        batch.add_object(LegacyObject("b", ObjectType.STORED_PROCEDURE, 50, ComplexityTier.MEDIUM, estimated_days=2.0))
        assert batch.total_estimated_days() == 3.0

    def test_objects_by_complexity(self):
        batch = MigrationBatch(1)
        batch.add_object(LegacyObject("a", ObjectType.VIEW, 10, ComplexityTier.LOW))
        batch.add_object(LegacyObject("b", ObjectType.STORED_PROCEDURE, 50, ComplexityTier.HIGH))
        assert len(batch.objects_by_complexity(ComplexityTier.HIGH)) == 1

    def test_completion_pct_zero(self):
        batch = MigrationBatch(1)
        batch.add_object(LegacyObject("a", ObjectType.VIEW, 10, ComplexityTier.LOW))
        assert batch.completion_pct() == 0.0

    def test_completion_pct_partial(self):
        batch = MigrationBatch(1)
        obj_a = LegacyObject("a", ObjectType.VIEW, 10, ComplexityTier.LOW)
        obj_a.status = MigrationStatus.MIGRATED
        obj_b = LegacyObject("b", ObjectType.VIEW, 10, ComplexityTier.LOW)
        batch.add_object(obj_a)
        batch.add_object(obj_b)
        assert batch.completion_pct() == 50.0

    def test_completion_pct_empty_batch(self):
        batch = MigrationBatch(1)
        assert batch.completion_pct() == 0.0


# --- MigrationPlanner ---

class TestMigrationPlanner:
    def test_register_and_get(self, planner):
        obj = planner.get("usp_HalfHourlyAgg")
        assert obj is not None
        assert obj.object_type == ObjectType.STORED_PROCEDURE

    def test_all_objects_count(self, planner):
        assert len(planner.all_objects()) == 3

    def test_by_status_pending(self, planner):
        pending = planner.by_status(MigrationStatus.PENDING)
        assert len(pending) == 3

    def test_by_complexity_high(self, planner):
        high = planner.by_complexity(ComplexityTier.HIGH)
        assert len(high) == 1

    def test_blocker_objects(self, planner):
        blockers = planner.blocker_objects()
        assert len(blockers) == 1
        assert blockers[0].object_name == "usp_HalfHourlyAgg"

    def test_unblocked_pending_excludes_dependent(self, planner):
        # vw_MeterReads depends on usp_HalfHourlyAgg which is still PENDING
        unblocked = planner.unblocked_pending()
        names = [o.object_name for o in unblocked]
        assert "vw_MeterReads" not in names

    def test_unblocked_pending_after_dependency_migrated(self, planner):
        planner.get("usp_HalfHourlyAgg").status = MigrationStatus.MIGRATED
        unblocked = planner.unblocked_pending()
        names = [o.object_name for o in unblocked]
        assert "vw_MeterReads" in names

    def test_build_batch_plan_respects_order(self, planner):
        batches = planner.build_batch_plan()
        # First batch must NOT contain vw_MeterReads (it depends on usp_HalfHourlyAgg)
        first_batch_names = [o.object_name for o in batches[0].objects]
        assert "vw_MeterReads" not in first_batch_names

    def test_build_batch_plan_count(self, planner):
        batches = planner.build_batch_plan()
        # usp_HalfHourlyAgg and usp_DailyTotals have no deps → batch 1
        # vw_MeterReads depends on usp_HalfHourlyAgg → batch 2
        assert len(batches) == 2

    def test_total_estimated_days(self, planner):
        assert planner.total_estimated_days() == pytest.approx(5.0, abs=0.01)

    def test_completion_pct_zero(self, planner):
        assert planner.completion_pct() == 0.0

    def test_completion_pct_after_migration(self, planner):
        planner.get("usp_HalfHourlyAgg").status = MigrationStatus.MIGRATED
        assert planner.completion_pct() == pytest.approx(33.33, abs=0.01)

    def test_high_priority_objects(self, planner):
        top = planner.high_priority_objects(top_n=2)
        assert top[0].object_name == "usp_HalfHourlyAgg"  # highest score

    def test_migration_summary_structure(self, planner):
        summary = planner.migration_summary()
        assert "total_objects" in summary
        assert "completion_pct" in summary
        assert "high_complexity_count" in summary
        assert summary["total_objects"] == 3

    def test_get_nonexistent_returns_none(self, planner):
        assert planner.get("nonexistent_proc") is None

    def test_empty_planner_completion(self):
        p = MigrationPlanner("empty")
        assert p.completion_pct() == 0.0
        assert p.total_estimated_days() == 0.0
