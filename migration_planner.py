"""
Migration Planner — models legacy SQL-to-Databricks migration planning:
stored procedure inventory, dependency mapping, complexity scoring,
migration batch planning, and cut-over validation.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class MigrationStatus(Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    MIGRATED = "MIGRATED"
    DECOMMISSIONED = "DECOMMISSIONED"
    BLOCKED = "BLOCKED"


class ObjectType(Enum):
    STORED_PROCEDURE = "STORED_PROCEDURE"
    VIEW = "VIEW"
    TABLE = "TABLE"
    SSIS_PACKAGE = "SSIS_PACKAGE"
    FUNCTION = "FUNCTION"


class ComplexityTier(Enum):
    LOW = "LOW"           # Simple SELECT / basic transformations — straight lift
    MEDIUM = "MEDIUM"     # Multi-join, window functions — PySpark rewrite
    HIGH = "HIGH"         # Cursor loops, dynamic SQL, complex business logic


class MigrationTarget(Enum):
    PYSPARK_JOB = "PYSPARK_JOB"
    DATABRICKS_SQL = "DATABRICKS_SQL"
    DBT_MODEL = "DBT_MODEL"
    DECOMMISSION = "DECOMMISSION"   # No downstream consumers — drop only


@dataclass
class LegacyObject:
    object_name: str
    object_type: ObjectType
    line_count: int
    complexity: ComplexityTier
    downstream_consumers: list[str] = field(default_factory=list)
    dependencies: list[str] = field(default_factory=list)   # other objects this depends on
    status: MigrationStatus = MigrationStatus.PENDING
    migration_target: Optional[MigrationTarget] = None
    estimated_days: float = 0.0
    notes: str = ""

    def has_downstream(self) -> bool:
        return len(self.downstream_consumers) > 0

    def is_blocker(self) -> bool:
        """True if other objects depend on this — must migrate first."""
        return len(self.downstream_consumers) > 0

    def dependency_count(self) -> int:
        return len(self.dependencies)

    def complexity_score(self) -> int:
        scores = {ComplexityTier.LOW: 1, ComplexityTier.MEDIUM: 3, ComplexityTier.HIGH: 5}
        base = scores[self.complexity]
        dep_bonus = min(self.dependency_count(), 3)
        consumer_bonus = min(len(self.downstream_consumers), 2)
        return base + dep_bonus + consumer_bonus


@dataclass
class MigrationBatch:
    batch_number: int
    objects: list[LegacyObject] = field(default_factory=list)

    def add_object(self, obj: LegacyObject) -> None:
        self.objects.append(obj)

    def total_estimated_days(self) -> float:
        return round(sum(o.estimated_days for o in self.objects), 1)

    def objects_by_complexity(self, complexity: ComplexityTier) -> list[LegacyObject]:
        return [o for o in self.objects if o.complexity == complexity]

    def migrated_count(self) -> int:
        return len([o for o in self.objects if o.status == MigrationStatus.MIGRATED])

    def completion_pct(self) -> float:
        if not self.objects:
            return 0.0
        return round(self.migrated_count() / len(self.objects) * 100, 2)


class MigrationPlanner:
    def __init__(self, project_name: str):
        self.project_name = project_name
        self._inventory: dict[str, LegacyObject] = {}

    def register(self, obj: LegacyObject) -> None:
        self._inventory[obj.object_name] = obj

    def get(self, object_name: str) -> Optional[LegacyObject]:
        return self._inventory.get(object_name)

    def all_objects(self) -> list[LegacyObject]:
        return list(self._inventory.values())

    def by_status(self, status: MigrationStatus) -> list[LegacyObject]:
        return [o for o in self._inventory.values() if o.status == status]

    def by_complexity(self, complexity: ComplexityTier) -> list[LegacyObject]:
        return [o for o in self._inventory.values() if o.complexity == complexity]

    def blocker_objects(self) -> list[LegacyObject]:
        """Objects that must be migrated before others can proceed."""
        return [o for o in self._inventory.values() if o.is_blocker()]

    def unblocked_pending(self) -> list[LegacyObject]:
        """Pending objects with no unresolved dependencies."""
        migrated_names = {o.object_name for o in self.by_status(MigrationStatus.MIGRATED)}
        return [
            o for o in self.by_status(MigrationStatus.PENDING)
            if all(dep in migrated_names for dep in o.dependencies)
        ]

    def build_batch_plan(self) -> list[MigrationBatch]:
        """Group objects into ordered migration batches respecting dependency order."""
        batches = []
        remaining = list(self._inventory.values())
        migrated_names: set[str] = set()
        batch_num = 1

        while remaining:
            # Objects whose dependencies are all satisfied
            ready = [
                o for o in remaining
                if all(dep in migrated_names for dep in o.dependencies)
            ]
            if not ready:
                break  # Circular dependency or truly blocked
            batch = MigrationBatch(batch_number=batch_num)
            for obj in ready:
                batch.add_object(obj)
                migrated_names.add(obj.object_name)
            batches.append(batch)
            remaining = [o for o in remaining if o.object_name not in migrated_names]
            batch_num += 1

        return batches

    def total_estimated_days(self) -> float:
        return round(sum(o.estimated_days for o in self._inventory.values()), 1)

    def completion_pct(self) -> float:
        if not self._inventory:
            return 0.0
        migrated = len(self.by_status(MigrationStatus.MIGRATED))
        return round(migrated / len(self._inventory) * 100, 2)

    def high_priority_objects(self, top_n: int = 5) -> list[LegacyObject]:
        """Highest complexity-score objects — migrate these first for maximum impact."""
        pending = self.by_status(MigrationStatus.PENDING)
        return sorted(pending, key=lambda o: o.complexity_score(), reverse=True)[:top_n]

    def migration_summary(self) -> dict:
        total = len(self._inventory)
        return {
            "project": self.project_name,
            "total_objects": total,
            "pending": len(self.by_status(MigrationStatus.PENDING)),
            "in_progress": len(self.by_status(MigrationStatus.IN_PROGRESS)),
            "migrated": len(self.by_status(MigrationStatus.MIGRATED)),
            "blocked": len(self.by_status(MigrationStatus.BLOCKED)),
            "completion_pct": self.completion_pct(),
            "total_estimated_days": self.total_estimated_days(),
            "high_complexity_count": len(self.by_complexity(ComplexityTier.HIGH)),
        }
