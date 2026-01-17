from airflow.decorators import dag
from airflow.operators.empty import EmptyOperator
from pendulum import timezone, datetime, duration
from include.dataset import DATASET_COCKTAIL

IST = timezone("Asia/Kolkata")

@dag(
    description="An ecom which will trigger by dataset",
    start_date=datetime(2025, 1, 1),
    schedule=[DATASET_COCKTAIL],
    catchup=False,
    tags=["dataset example"],
    default_args={"retries": 1},
    dagrun_timeout=duration(minutes=20)
)
def ecom():

    extract_data = EmptyOperator(
        task_id='extract_data'
    )
        
    
ecom()
        
    
    