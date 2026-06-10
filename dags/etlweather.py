from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime, timedelta
import requests
import json

LATITUDE = '17.3850'
LONGITUDE = '78.4867'

POSTGRES_CON_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
}

## DAG 
with DAG(
         dag_id="weather_etl_pipline",
          start_date=datetime(2025, 1, 1),
          schedule="@daily",
          catchup=False,
         ) as dags:
  @task()
  def extract_weather_data():
    """EXtract weathler data from open_meteo api uisng ariflow connection."""
    ## use HTTP hook to get connection details from airlow

    http_hook = HttpHook(http_conn_id= API_CONN_ID,  method = 'GET')

    ## build the api endpoint 
    ## https://api.open-meteo.com/v1/forecast?latitude=51.507&longitude=-0.1278&current_weather=true
    endpoint = f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'

    ## make ther erequest via the http hook 
    response = http_hook.run(endpoint)
    if response.status_code == 200:
      return response.json()
    else:
      raise Exception(f"failed to fecthc eweather data: {response.status_code}")
    
  @task()
  def transform_weather_data(weather_data):
    """tranfrom the extracted weather data."""

    
    current_weather = weather_data['current_weather']
    tranform_data = {
       'city': "Hyderabad",
       'latitude':LATITUDE,
       'longitude':LONGITUDE,
       'temperature':current_weather['temperature'],
       'windspeed': current_weather['windspeed'],
       'winddirection': current_weather['winddirection'],
       'weathercode' : current_weather['weathercode']
    }
    return tranform_data
  
  @task()
  def load_weather_data(transform_data):
    """Load trnsformed data in into postgressql"""
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CON_ID)
    conn = pg_hook.get_conn()
    cursor = conn.cursor()


    # create table if it doesnot exist

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_data (
                latitude FLOAT,
                longitude FLOAT,
                temperature FLOAT,
                windspeed FLOAT,
                winddirection FLOAT,
                weathercode INT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                   );
     """)
    

    ## INSERT TRANFORMED DATA INTO THE TABLE

    cursor.execute("""
       INSERT INTO weather_data (latitude , longitude, temperature , windspeed, winddirection, weathercode)
                   VALUES (%s , %s, %s, %s, %s, %s)
         """,
         (
           transform_data['latitude'],
           transform_data['longitude'],
           transform_data['temperature'],
           transform_data['windspeed'],
           transform_data['winddirection'],
           transform_data['weathercode']
         )
         )
      
    conn.commit()
    cursor.close()


    ## DAG workflow - ETL pipline 

  weather_data = extract_weather_data()
  transformed_data = transform_weather_data(weather_data)
  load_weather_data(transformed_data)