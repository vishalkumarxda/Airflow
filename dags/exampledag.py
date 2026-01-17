from airflow.decorators import dag
from airflow.operators.empty import EmptyOperator
from pendulum import timezone, datetime, duration

@dag(
    description="An example dag",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False
)
def ecom():

    first_task = EmptyOperator(
        task_id='first'
    )
    
ecom()