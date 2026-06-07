from airflow.decorators import dag, task
from datetime import datetime
import pandas as pd


@dag(
    schedule="0 * * * *",  # щогодини
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["etl"]
)
def simple_etl():

    @task
    def extract():
        data = {
            "id": 1,
            "user": {
                "name": "Yana",
                "email": "yana@example.com"
            },
            "address": {
                "city": "Chernivtsi",
                "country": "Ukraine"
            }
        }

        print("Extracted JSON:")
        print(data)

        return data

    @task
    def transform(data):
        flattened = {
            "id": data["id"],
            "name": data["user"]["name"],
            "email": data["user"]["email"],
            "city": data["address"]["city"],
            "country": data["address"]["country"]
        }

        print("Transformed JSON:")
        print(flattened)

        return flattened

    @task
    def load(data):
        df = pd.DataFrame([data])

        print("Loaded DataFrame:")
        print(df)

    raw_data = extract()
    transformed_data = transform(raw_data)
    load(transformed_data)


simple_etl()