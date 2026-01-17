from airflow.decorators import dag, task_group, task
from airflow.operators.python import PythonOperator
from pendulum import datetime
from include.dataset import DATASET_COCKTAIL
from include.tasks import _get_cocktail, _check_size, _validate_fields
import json
import os
from airflow.utils.trigger_rule import TriggerRule

def _handle_failed_dag_run(context):
    print(f"""Dag run failed with the task {context["task_instance"].task_id} for the data interval between 
          {context["data_interval_start"]} and {context["data_interval_end"]}
    """)
   

@dag(
    description="this is extracting the data form the api",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["extractor", "api"],
    on_failure_callback=_handle_failed_dag_run
)

def extractor():
    
    get_cocktail = PythonOperator(
        task_id='get_cocktail',
        python_callable=_get_cocktail,
        outlets=[DATASET_COCKTAIL]   
    )
    
    @task_group
    def verified_cocktails():
        
        check_size = PythonOperator(
            task_id='check_size',
            python_callable=_check_size
        )
        
        validate_fields = PythonOperator(
            task_id='validate_fields',
            python_callable=_validate_fields
        )
            
        check_size >> validate_fields
    
    @task.branch
    def branch_cocktail_type():
        
        with open(DATASET_COCKTAIL.uri, 'r') as f:
            data = json.load(f)
            
        if data['drinks'][0]['strAlcoholic'] == "Alcoholic":
            return 'alcoholic_drink'
        return 'non_alcoholic_drink'
     
    @task()
    def alcoholic_drink():
        print('Alcoholic')
        
    @task()
    def non_alcoholic_drink():
        print('Non Alcoholic')
    
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS, templates_dict={'the_current_date': '{{ds}}'})
    def clean_data(templates_dict):
        if os.path.exists(DATASET_COCKTAIL.uri):
            os.remove(DATASET_COCKTAIL.uri)
        else:
            print("File does not exists")
        print(f"data cleaned for the date {templates_dict['the_current_date']} ")   
            
    get_cocktail >> verified_cocktails() >> branch_cocktail_type() >> [alcoholic_drink(), non_alcoholic_drink()] >> clean_data()
    
My_extractor = extractor()

if __name__ == "__main__":
    My_extractor.test()

