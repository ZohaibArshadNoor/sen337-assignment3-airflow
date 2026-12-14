from datetime import datetime, timedelta
from pathlib import Path
import json

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator


DATA_DIR = Path(__file__).resolve().parent / "data"
INPUT_FILE = DATA_DIR / "model_predictions.json"
RESULT_FILE = DATA_DIR / "model_score.json"


def ingest_data():
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    predictions = [
        {"actual": 1, "predicted": 1},
        {"actual": 1, "predicted": 1},
        {"actual": 0, "predicted": 0},
        {"actual": 1, "predicted": 1},
        {"actual": 0, "predicted": 1},
        {"actual": 1, "predicted": 1},
        {"actual": 0, "predicted": 0},
        {"actual": 1, "predicted": 0},
        {"actual": 0, "predicted": 0},
        {"actual": 1, "predicted": 1},
    ]

    with open(INPUT_FILE, "w") as file:
        json.dump(predictions, file)

    print("Prediction data ingested successfully.")


def validate_data():
    with open(INPUT_FILE, "r") as file:
        predictions = json.load(file)

    if not predictions:
        raise ValueError("Dataset is empty.")

    for row in predictions:
        if "actual" not in row or "predicted" not in row:
            raise ValueError("Missing required fields.")

        if row["actual"] not in [0, 1] or row["predicted"] not in [0, 1]:
            raise ValueError("Invalid prediction values.")

    print(f"Validation successful. Records: {len(predictions)}")


def score_model(ti):
    with open(INPUT_FILE, "r") as file:
        predictions = json.load(file)

    correct = sum(
        1 for row in predictions
        if row["actual"] == row["predicted"]
    )

    accuracy = correct / len(predictions)

    result = {
        "accuracy": accuracy,
        "correct": correct,
        "total": len(predictions),
    }

    with open(RESULT_FILE, "w") as file:
        json.dump(result, file)

    # Push score to XCom
    ti.xcom_push(key="accuracy", value=accuracy)

    print(f"Model accuracy: {accuracy:.2%}")


def evaluate_model(ti):
    accuracy = ti.xcom_pull(
        task_ids="score_model",
        key="accuracy"
    )

    if accuracy is None:
        raise ValueError("Accuracy not found in XCom.")

    print(f"Evaluating model accuracy: {accuracy:.2%}")

    return accuracy


def choose_model_path(ti):
    accuracy = ti.xcom_pull(
        task_ids="evaluate_model"
    )

    if accuracy >= 0.80:
        return "promote_model"

    return "reject_model"


def promote_model():
    print("Model approved. Promoting model to production.")


def reject_model():
    print("Model rejected. Further training is required.")


default_args = {
    "owner": "student",
    "retries": 2,
    "retry_delay": timedelta(seconds=5),
}


with DAG(
    dag_id="student_model_branching_pipeline",
    description="ML model evaluation pipeline with branching and XCom",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["assignment", "branching", "machine-learning"],
) as dag:

    ingest = PythonOperator(
        task_id="ingest_data",
        python_callable=ingest_data,
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    score = PythonOperator(
        task_id="score_model",
        python_callable=score_model,
    )

    evaluate = PythonOperator(
        task_id="evaluate_model",
        python_callable=evaluate_model,
    )

    choose_path = BranchPythonOperator(
        task_id="choose_model_path",
        python_callable=choose_model_path,
    )

    promote = PythonOperator(
        task_id="promote_model",
        python_callable=promote_model,
    )

    reject = PythonOperator(
        task_id="reject_model",
        python_callable=reject_model,
    )

    ingest >> validate >> score >> evaluate >> choose_path
    choose_path >> [promote, reject]
