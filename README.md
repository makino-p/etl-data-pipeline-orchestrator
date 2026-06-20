# etl-data-pipeline-orchestrator

> ETL — Pipeline Orchestrator with Checkpointing

`ETL` `Pipeline` `Pandas` `Automation` `CSV`

---

## Overview

Create a production-style ETL pipeline orchestrator with checkpointing and recovery.

Requirements:
- Generate a complex HR + Payroll dataset:
  * employees.csv (300 rows): emp_id, name, dept, role, hire_date, salary, manager_id
  * attendance.csv (6000 rows = 300 employees × 20 working days):
    emp_id, date, clock_in, clock_out, hours_worked, overtime, leave_type
  * payroll_rates.csv (20 rows): dept, role, base_rate, overtime_rate, tax_bracket

- PipelineOrchestrator class:
  * register_stage(name, fn, depends_on=[]) — DAG of stages
  * run(resume=False) — execute in dependency order, skip

## Features

- Generate a complex HR + Payroll dataset:
- employees.csv (300 rows): emp_id, name, dept, role, hire_date, salary, manager_id
- attendance.csv (6000 rows = 300 employees × 20 working days):
- payroll_rates.csv (20 rows): dept, role, base_rate, overtime_rate, tax_bracket
- PipelineOrchestrator class:
- register_stage(name, fn, depends_on=[]) — DAG of stages
- run(resume=False) — execute in dependency order, skip completed if resume
- checkpoint(stage_name, result_df) — save stage output to checkpoints/stage.parquet
- load_checkpoint(stage_name) → DataFrame or None if not exists
- log_stage(name, status, rows_in, rows_out, elapsed) — structured logging
- validate_output(df, stage_name) → raise if empty or too few rows
- generate_lineage_report() → which stage produced each output column
- Pipeline stages (each as a function):
- Save: checkpoint files per stage, final reports, pipeline_log.csv, lineage.json
- Print: stage-by-stage timing table, total pipeline time, rows processed

---

## Tech Stack

| Library | Purpose |
|---|---|
| `numpy` | Data processing |
| `pandas` | Data processing |

---

## Quick Start

```bash
git clone https://github.com/makino-p/etl-data-pipeline-orchestrator.git
cd etl-data-pipeline-orchestrator
pip install numpy pandas
python solution.py
```

## Dependencies

```bash
pip install numpy pandas
```

## Key Functions

- `extract_employees()`
- `extract_attendance()`
- `extract_rates()`
- `clean_employees()`
- `clean_attendance()`
- `join_data()`
- `calculate_payroll()`
- `aggregate_monthly()`
- `load_report()`
- `generate_sample_data()`
- `register_stage()`
- `run()`
- `checkpoint()`
- `load_checkpoint()`
- `generate_lineage_report()`

## Output Files

| File | Description |
|---|---|
| `.git` | Generated output |
| `attendance.csv` | Generated output |
| `checkpoints` | Generated output |
| `employees.csv` | Generated output |
| `lineage.json` | Generated output |
| `monthly_summary.csv` | Generated output |
| `payroll_rates.csv` | Generated output |
| `payroll_report.xlsx` | Generated output |
| `pipeline_log.csv` | Generated output |

---

## Project Stats

- **Lines of code**: 383
- **Functions**: 21
- **Output files**: 9

---

## Skills Demonstrated

`ETL` `Pipeline` `Pandas` `Automation` `CSV`

---

## License

MIT
