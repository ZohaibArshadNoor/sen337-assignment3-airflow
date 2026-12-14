# SEN 337 Assignment 3: Apache Airflow DAGs

## Student Information
- **Name:** Zohaib Arshad Noor
- **Enrollment Number:** 02-131232-066
- **Course:** SEN 337
- **Semester:** Fall 2026

## Project Overview

This repository contains three Apache Airflow DAGs demonstrating parallel execution, branching workflows, XCom communication, scheduled execution, and idempotent report generation.

## Technology Stack
- Apache Airflow 2.10.5
- Python 3.10
- PostgreSQL
- Ubuntu on WSL
- LocalExecutor

## DAG Implementations

### 1. Fan-out/Fan-in Pipeline
**File:** `dags/dag1_fan_out_fan_in.py`

This DAG processes student performance data.

Tasks:
1. Generate student data.
2. Clean the data.
3. Calculate average score.
4. Calculate pass rate.
5. Generate the final report.

The average and pass-rate tasks execute in parallel. The final report uses a non-default `ALL_DONE` trigger rule.

### 2. Branching ML Pipeline
**File:** `dags/dag2_branching_pipeline.py`

This DAG evaluates a model using prediction data.

Tasks:
1. Ingest data.
2. Validate data.
3. Score the model.
4. Evaluate model accuracy.
5. Choose a branch.
6. Promote the model.
7. Reject the model.

It uses BranchPythonOperator and XCom. Tasks are configured with two retries and a five-second retry delay.

The model achieves 80% accuracy in the sample execution, so the promotion branch runs and the rejection branch is skipped.

### 3. Scheduled and Idempotent Pipeline
**File:** `dags/dag3_scheduled_idempotent.py`

This DAG generates a daily student performance report.

Features:
- Daily cron schedule: `0 8 * * *`
- BashOperator tasks.
- `catchup=False`.
- Output filenames include the logical date.
- Rerunning the same DAG run overwrites the existing report.

The catchup setting is disabled to prevent Airflow from automatically creating historical scheduled runs.

## Installation and Setup

Python version: 3.10

Apache Airflow version: 2.10.5

Install dependencies using the official Airflow constraints file for Python 3.10.

Run the DAGs using PostgreSQL and LocalExecutor.

Set the DAG folder to the repository's `dags/` directory.

## Repository Structure

```text
sen337-assignment3-airflow/
├── dags/
│   ├── dag1_fan_out_fan_in.py
│   ├── dag2_branching_pipeline.py
│   └── dag3_scheduled_idempotent.py
├── screenshots/
├── README.md
├── requirements.txt
└── .gitignore
```

## Screenshots

Screenshots of all three DAG graphs and successful executions are available in the `screenshots/` directory.

## Execution Results

- DAG 1: All five tasks completed successfully, with parallel execution verified.
- DAG 2: Model achieved 80% accuracy. Promotion branch succeeded and rejection branch was skipped.
- DAG 3: Daily reports were generated successfully using logical-date-based filenames.

## Author

Zohaib Arshad Noor

