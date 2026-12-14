
from datetime import datetime
from pathlib import Path
import csv
import json

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule


DATA_DIR = Path(__file__).resolve().parent / "data"


def generate_data():
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    records = [
        ["Ali", 85],
        ["Ahmed", 72],
        ["Sara", 91],
        ["Fatima", 45],
        ["Usman", 60],
        ["Ayesha", 35],
    ]

    with open(DATA_DIR / "students.csv", "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["name", "score"])
        writer.writerows(records)


def clean_data():
    with open(DATA_DIR / "students.csv", newline="") as file:
        rows = list(csv.DictReader(file))

    cleaned = [
        {"name": row["name"], "score": int(row["score"])}
        for row in rows
        if row["score"].isdigit()
    ]

    with open(DATA_DIR / "cleaned.json", "w") as file:
        json.dump(cleaned, file)


def calculate_average():
    with open(DATA_DIR / "cleaned.json") as file:
        students = json.load(file)

    average = sum(s["score"] for s in students) / len(students)

    with open(DATA_DIR / "average.json", "w") as file:
        json.dump({"average": round(average, 2)}, file)


def calculate_pass_rate():
    with open(DATA_DIR / "cleaned.json") as file:
        students = json.load(file)

    passed = sum(1 for s in students if s["score"] >= 50)
    rate = (passed / len(students)) * 100

    with open(DATA_DIR / "pass_rate.json", "w") as file:
        json.dump({"pass_rate": round(rate, 2)}, file)


def generate_report():
    average_file = DATA_DIR / "average.json"
    pass_file = DATA_DIR / "pass_rate.json"

    average = json.load(open(average_file))["average"] if average_file.exists() else "Unavailable"
    pass_rate = json.load(open(pass_file))["pass_rate"] if pass_file.exists() else "Unavailable"

    report = {
        "average_score": average,
        "pass_rate": pass_rate,
    }

    with open(DATA_DIR / "final_report.json", "w") as file:
        json.dump(report, file, indent=4)


with DAG(
    dag_id="student_performance_fan_out_fan_in",
    description="Student performance analysis using parallel tasks",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["sen337", "fan-out-fan-in"],
) as dag:

    generate = PythonOperator(
        task_id="generate_student_data",
        python_callable=generate_data,
    )

    clean = PythonOperator(
        task_id="clean_student_data",
        python_callable=clean_data,
    )

    average = PythonOperator(
        task_id="calculate_average",
        python_callable=calculate_average,
    )

    pass_rate = PythonOperator(
        task_id="calculate_pass_rate",
        python_callable=calculate_pass_rate,
    )

    report = PythonOperator(
        task_id="generate_final_report",
        python_callable=generate_report,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    generate >> clean
    clean >> [average, pass_rate]
    [average, pass_rate] >> report

