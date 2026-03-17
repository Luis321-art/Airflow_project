from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd

# Определяем аргументы DAG'а по умолчанию
default_args = {
    'owner': 'finance_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Функция сохранения данных в базу
def save_to_db():
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    data = pd.read_csv("/root/airflow/dags/csv/Ecommerce_public.csv")
    for index, row in data.iterrows():  # Обратите внимание на iterrows(), чтобы получать индекс и ряд
        postgres_hook.run(
            """
            INSERT INTO public.ecommerce_public (category, final_price) 
            VALUES (%s, %s)
            """,
            parameters=(row['Category'], float(row['Final_Price']))  # Преобразование в float
        )

# Создаем DAG
with DAG(
    dag_id='csv_dag',
    default_args=default_args,
    description='DAG для работы с таблицей категорий в PostgreSQL (с SQLExecuteQueryOperator)',
    schedule='@once',
    catchup=False,
    tags=['finance', 'postgres', 'sql'],
) as dag:

    # Задача 1: Создать таблицу Ecommerce_public (используем SQLExecuteQueryOperator)
    create_client_table = SQLExecuteQueryOperator(
        task_id='create_ecommerce_table',
        conn_id='postgres_default', 
        sql='sql/Ecommerce_public.sql'
    )

    # Задача 2: Сохраняем данные в PostgreSQL
    python_task = PythonOperator(
        task_id='save_to_database',
        python_callable=save_to_db
    )

    # Задача 3: Группировка по категориям
    get_group_categories = SQLExecuteQueryOperator(
        task_id='group_category',
        conn_id='postgres_default',
        sql='SELECT category, sum (final_price) FROM public.ecommerce_public group by category ORDER BY category desc;',
    )

    # Устанавливаем зависимости между задачами
    create_client_table >> python_task >> get_group_categories
