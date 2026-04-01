# databricks-energy-pipeline-poc

A Python POC demonstrating Databricks/AWS energy data engineering capabilities: operational energy interval data pipeline processing, legacy SQL-to-Databricks migration planning, and Power BI dataset preparation for reporting delivery.

## Domain Coverage

| Module | Concepts Demonstrated |
|--------|-----------------------|
| `energy_pipeline.py` | Interval meter data ingestion, energy calculations, SLA-bounded stage execution |
| `migration_planner.py` | Legacy SQL stored procedure inventory, dependency mapping, complexity scoring, batch planning |
| `powerbi_dataset_builder.py` | DAX-ready dataset preparation, refresh scheduling, dataset health monitoring |

## Key Features

- **Energy Pipeline** — models smart meter interval data processing (half-hourly, hourly, daily); SLA monitoring per stage; end-to-end drop rate tracking; ACTUAL/ESTIMATED/MISSING read classification
- **Migration Planner** — legacy object inventory (stored procedures, views, SSIS); dependency graph ordering; complexity scoring (LOW/MEDIUM/HIGH); batch plan generation respecting dependency order; completion tracking
- **Power BI Dataset Builder** — pre-aggregated Databricks SQL Warehouse dataset modelling; refresh schedule management (15-minute incremental to full daily); slow-refresh detection; date dimension validation

## Tech Stack

- Python 3.11 — dataclasses, enums, type hints
- pytest — 90+ unit tests, zero external dependencies

## Running Tests

```bash
python -m pytest tests/ -v --tb=short
```

## Project Structure

```
databricks-energy-pipeline-poc/
├── energy_pipeline.py           # Interval data processing & SLA monitoring
├── migration_planner.py         # Legacy SQL migration planning
├── powerbi_dataset_builder.py   # Power BI dataset preparation
└── tests/
    ├── test_energy_pipeline.py
    ├── test_migration_planner.py
    └── test_powerbi_dataset_builder.py
```
