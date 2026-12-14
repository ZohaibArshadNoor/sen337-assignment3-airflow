from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


OUTPUT_DIR = Path(__file__).resolve().parent / "output"


with DAG(
    dag_id="daily_student_performance_report",
    description="Daily scheduled and idempotent student performance report",
    start_date=datetime(2026, 12, 1),
    schedule="0 8 * * *",
    catchup=False,
    tags=["assignment", "scheduled", "idempotent"],
) as dag:

    create_directory = BashOperator(
        task_id="create_output_directory",
        bash_command=f"mkdir -p '{OUTPUT_DIR}'",
    )

    generate_report = BashOperator(
        task_id="generate_daily_report",
        bash_command=(
            f"echo 'Student Performance Report' > "
            f"'{OUTPUT_DIR}/student_report_{{{{ ds }}}}.txt' && "
            f"echo 'Report Date: {{{{ ds }}}}' >> "
            f"'{OUTPUT_DIR}/student_report_{{{{ ds }}}}.txt' && "
            f"echo 'Average Score: 64.67' >> "
            f"'{OUTPUT_DIR}/student_report_{{{{ ds }}}}.txt' && "
            f"echo 'Pass Rate: 66.67%' >> "
            f"'{OUTPUT_DIR}/student_report_{{{{ ds }}}}.txt'"
        ),
    )

    verify_report = BashOperator(
        task_id="verify_report",
        bash_command=(
            f"test -f '{OUTPUT_DIR}/student_report_{{{{ ds }}}}.txt' "
            "&& echo 'Report generated successfully.'"
        ),
    )

    display_report = BashOperator(
        task_id="display_report",
        bash_command=(
            f"cat '{OUTPUT_DIR}/student_report_{{{{ ds }}}}.txt'"
        ),
    )

    create_directory >> generate_report >> verify_report >> display_report
