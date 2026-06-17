from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import os
import json
import psycopg2
from psycopg2.extras import Json

default_args = {
    'owner': 'karan',
    'depends_on_past': False,
    'retries': 1,
}

base_url = 'https://api.openf1.org/v1'


def extract_f1_session():
    quali_session_key = None
    race_session_key = None

    session_url = get_session_url()
    print("Session URL:", session_url)

    session_data = fetch_api_data(session_url)
    print("Session data:", session_data)

    for session in session_data:
        print("Session name:", session.get("session_name"))

        if session["session_name"] == 'Qualifying':
            quali_session_key = session['session_key']

        if session['session_name'] == 'Race':
            race_session_key = session['session_key']

    print("Quali session key:", quali_session_key)
    print("Race session key:", race_session_key)

    if not quali_session_key or not race_session_key:
        raise Exception("Could not find qualifying or race session key")

    driver_url = get_driver_url(race_session_key)
    quali_result_url = get_qualifying_url(quali_session_key)
    race_result_url = get_race_url(race_session_key)
    race_laps_url = get_race_laps_url(race_session_key)
    weather_url = get_weather_url(race_session_key)
    stints_url = get_stints_url(race_session_key)

    print("Driver URL:", driver_url)
    print("Quali result URL:", quali_result_url)
    print("Race result URL:", race_result_url)
    print("Race laps URL:", race_laps_url)
    print("Weather URL:", weather_url)
    print("Stints URL:", stints_url)

    drivers_data = fetch_api_data(driver_url)
    quali_result_data = fetch_api_data(quali_result_url)
    race_result_data = fetch_api_data(race_result_url)
    race_laps_data = fetch_api_data(race_laps_url)
    weather_data = fetch_api_data(weather_url)
    stints_data = fetch_api_data(stints_url)

    save_json_file(drivers_data, '/opt/airflow/data/raw_data/drivers.json')
    save_json_file(quali_result_data, '/opt/airflow/data/raw_data/quali_results.json')
    save_json_file(race_result_data, '/opt/airflow/data/raw_data/race_results.json')
    save_json_file(race_laps_data, '/opt/airflow/data/raw_data/race_laps.json')
    save_json_file(weather_data, '/opt/airflow/data/raw_data/weather.json')
    save_json_file(stints_data, '/opt/airflow/data/raw_data/stints.json')


def get_session_url():
    return f"{base_url}/sessions?year=2024&country_name=Monaco"


def get_driver_url(session_key):
    return f"{base_url}/drivers?session_key={session_key}"


def get_qualifying_url(quali_session_key):
    return f"{base_url}/session_result?session_key={quali_session_key}"


def get_race_url(race_session_key):
    return f"{base_url}/session_result?session_key={race_session_key}"


def get_race_laps_url(race_session_key):
    return f"{base_url}/laps?session_key={race_session_key}"


def get_weather_url(race_session_key):
    return f"{base_url}/weather?session_key={race_session_key}"


def get_stints_url(race_session_key):
    return f"{base_url}/stints?session_key={race_session_key}"


def fetch_api_data(url):
    print("Fetching:", url)
    response = requests.get(url)
    print("Status code:", response.status_code)

    if response.status_code == 200:
        return response.json()
    else:
        print("Response text:", response.text)
        raise Exception(f"failed to fetch data with status code {response.status_code}")


def save_json_file(data, path):
    
    folder  = os.path.dirname(path)
    os.makedirs(folder,exist_ok=True)

    print("Saving file to:", path)
    with open(path, 'w') as file:
        json.dump(data, file, indent=4)


def read_json_file(path):

    folder = os.path.dirname(path)
    os.makedirs(folder, exist_ok=True)

    with open(path, 'r') as file:
        return json.load(file)
    
def transform_race_result():
    raw_data = read_json_file('/opt/airflow/data/raw_data/race_results.json')
    cleaned_data = []
    for record in raw_data:
        clean_record = {
            'position': record.get('position'),
            'driver_number': record.get('driver_number'),
            'number_of_laps': record.get('number_of_laps'),
            'dnf': record.get('dnf'),
            'dns': record.get('dns'),
            'dsq': record.get('dsq'),
            'duration': record.get('duration'),
            'gap_to_leader': record.get('gap_to_leader'),
            'meeting_key': record.get('meeting_key'),
            'session_key': record.get('session_key'),
        }
        cleaned_data.append(clean_record)

    save_json_file(cleaned_data, '/opt/airflow/data/cleaned_data/race_results_cleaned.json')

def transform_qualifying_result():
    raw_data = read_json_file('/opt/airflow/data/raw_data/quali_results.json')
    cleaned_data = []
    for record in raw_data:
        clean_record = {
            'position': record.get('position'),
            'driver_number': record.get('driver_number'),
            'dnf': record.get('dnf'),
            'dns': record.get('dns'),
            'dsq': record.get('dsq'),
            'duration': record.get('duration'),
            'gap_to_leader': record.get('gap_to_leader'),
            'meeting_key': record.get('meeting_key'),
            'session_key': record.get('session_key'),
        }
        cleaned_data.append(clean_record)

    save_json_file(cleaned_data, '/opt/airflow/data/cleaned_data/quali_results_cleaned.json')

def transform_driver():
    raw_data = read_json_file('/opt/airflow/data/raw_data/drivers.json')
    cleaned_data = []
    for record in raw_data:
        cleaned_record = {
            'meeting_key': record.get('meeting_key'),
            'session_key': record.get('session_key'),
            'driver_number': record.get('driver_number'),
            'broadcast_name': record.get('broadcast_name'),
            'full_name': record.get('full_name'),
            'team_name': record.get('team_name'),
            'country_code': record.get('country_code'),
        }
        cleaned_data.append(cleaned_record)
        
    save_json_file(cleaned_data, '/opt/airflow/data/cleaned_data/drivers_cleaned.json')

def transform_race_laps():
    raw_data = read_json_file('/opt/airflow/data/raw_data/race_laps.json')
    cleaned_data = []
    for record in raw_data:
        cleaned_record = {
            'meeting_key': record.get('meeting_key'),
            'session_key': record.get('session_key'),
            'driver_number': record.get('driver_number'),
            'lap_number': record.get('lap_number'),
            'duration_sector_1': record.get('duration_sector_1'),
            'duration_sector_2': record.get('duration_sector_2'),
            'duration_sector_3': record.get('duration_sector_3'),
            'i1_speed': record.get('i1_speed'),
            'i2_speed': record.get('i2_speed'),
            'is_pit_out_lap': record.get('is_pit_out_lap'),
            'lap_duration': record.get('lap_duration'),
            'st_speed': record.get('st_speed')
        }
        cleaned_data.append(cleaned_record)

    save_json_file(cleaned_data, '/opt/airflow/data/cleaned_data/race_laps_cleaned.json')

def transform_stints():
    raw_data = read_json_file('/opt/airflow/data/raw_data/stints.json')
    cleaned_data = []
    for record in raw_data:
        cleaned_record = {
            'meeting_key': record.get('meeting_key'),
            'session_key': record.get('session_key'),
            'driver_number': record.get('driver_number'),
            'lap_start': record.get('lap_start'),
            'lap_end': record.get('lap_end'),
            'compound': record.get('compound'),
            'tyre_age_at_start': record.get('tyre_age_at_start')
        }
        cleaned_data.append(cleaned_record)

    save_json_file(cleaned_data, '/opt/airflow/data/cleaned_data/stints_cleaned.json')

def transform_weather():
    raw_data = read_json_file('/opt/airflow/data/raw_data/weather.json')
    cleaned_data = []
    for record in raw_data:
        cleaned_record = {
            'session_key': record.get('session_key'),
            'meeting_key': record.get('meeting_key'),
            'humidity': record.get('humidity'),
            'air_temperature': record.get('air_temperature'),
            'pressure': record.get('pressure'),
            'track_temperature': record.get('track_temperature'),
            'wind_speed': record.get('wind_speed'),
            'wind_direction': record.get('wind_direction'),
            'rainfall': record.get('rainfall')
        }
        cleaned_data.append(cleaned_record)

    save_json_file(cleaned_data, '/opt/airflow/data/cleaned_data/weather_cleaned.json')

def connect_to_postgres():
    db_config = {
    "host": "postgres",
    "database": "airflow",
    "user": "airflow",
    "password": "airflow",
    }
    connections = psycopg2.connect(
        host = db_config["host"],
        database = db_config["database"],
        user = db_config["user"],
        password = db_config["password"]
    )
    return connections

def load_drivers_to_postgres():
    connections = connect_to_postgres()
    cursors = connections.cursor()

    records = read_json_file('/opt/airflow/data/cleaned_data/drivers_cleaned.json')

    create_table_query = """
    CREATE TABLE IF NOT EXISTS dim_drivers(
        meeting_key INT NOT NULL,
        session_key INT NOT NULL,
        driver_number INT PRIMARY KEY,
        broadcast_name TEXT,
        full_name TEXT,
        team_name TEXT,
        country_code TEXT
        );
        """
    
    cursors.execute(create_table_query)

    insert_query = """
    INSERT INTO dim_drivers (
        driver_number,
        meeting_key,
        session_key,
        broadcast_name,
        full_name,
        team_name,
        country_code
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (driver_number)
    DO UPDATE SET
        meeting_key = EXCLUDED.meeting_key,
        session_key = EXCLUDED.session_key,
        broadcast_name = EXCLUDED.broadcast_name,
        full_name = EXCLUDED.full_name,
        team_name = EXCLUDED.team_name,
        country_code = EXCLUDED.country_code;
    """

    for record in records:
        cursors.execute(insert_query, 
            (
                record.get('meeting_key'),
                record.get('session_key'),
                record.get('driver_number'),
                record.get('broadcast_name'),
                record.get('full_name'),
                record.get('team_name'),
                record.get('country_code')
            )
        )

    connections.commit()
    cursors.close()
    connections.close()

def load_quali_results_to_postgres():
    records = read_json_file('/opt/airflow/data/cleaned_data/quali_results_cleaned.json')

    connection = connect_to_postgres()
    cursor = connection.cursor()

    create_table_query = """
    CREATE TABLE IF NOT EXISTS fact_qualifying_results (
        id SERIAL PRIMARY KEY,
        position INT,
        driver_number INT,
        dnf BOOLEAN,
        dns BOOLEAN,
        dsq BOOLEAN,
        duration JSONB,
        gap_to_leader JSONB,
        meeting_key INT,
        session_key INT,
        CONSTRAINT unique_qualifying_result UNIQUE (session_key, driver_number),
        CONSTRAINT fk_driver FOREIGN KEY (driver_number) REFERENCES dim_drivers(driver_number)
    );
    """

    cursor.execute(create_table_query)

    insert_query = """
    INSERT INTO fact_qualifying_results (
        position,
        driver_number,
        dnf,
        dns,
        dsq,
        duration,
        gap_to_leader,
        meeting_key,
        session_key
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (session_key, driver_number)
    DO UPDATE SET
        position = EXCLUDED.position,
        dnf = EXCLUDED.dnf,
        dns = EXCLUDED.dns,
        dsq = EXCLUDED.dsq,
        duration = EXCLUDED.duration,
        gap_to_leader = EXCLUDED.gap_to_leader,
        meeting_key = EXCLUDED.meeting_key;
    """

    for record in records:
        cursor.execute(
            insert_query,
            (
                record.get("position"),
                record.get("driver_number"),
                record.get("dnf"),
                record.get("dns"),
                record.get("dsq"),
                Json(record.get("duration")),
                Json(record.get("gap_to_leader")),
                record.get("meeting_key"),
                record.get("session_key")
            )
        )

    connection.commit()
    cursor.close()
    connection.close()

def load_race_laps_to_postgres():
    records = read_json_file('/opt/airflow/data/cleaned_data/race_laps_cleaned.json')

    connection = connect_to_postgres()
    cursor = connection.cursor()

    drop_table_query = """
    DROP TABLE IF EXISTS fact_race_laps CASCADE;
    """

    create_table_query = """
    CREATE TABLE IF NOT EXISTS fact_race_laps (
        id SERIAL PRIMARY KEY,
        session_key INT,
        meeting_key INT,
        driver_number INT,
        lap_number INT,
        lap_duration DOUBLE PRECISION,
        duration_sector_1 DOUBLE PRECISION,
        duration_sector_2 DOUBLE PRECISION,
        duration_sector_3 DOUBLE PRECISION,
        i1_speed INT,
        i2_speed INT,
        st_speed INT,
        CONSTRAINT unique_race_lap UNIQUE (driver_number, session_key, lap_number),
        CONSTRAINT fk_driver FOREIGN KEY (driver_number) REFERENCES dim_drivers(driver_number)
    );
    """

    cursor.execute(drop_table_query)
    cursor.execute(create_table_query)

    insert_query = """
    INSERT INTO fact_race_laps (
        session_key,
        meeting_key,
        driver_number,
        lap_number,
        lap_duration,
        duration_sector_1,
        duration_sector_2,
        duration_sector_3,
        i1_speed,
        i2_speed,
        st_speed
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """

    for record in records:
        cursor.execute(
            insert_query,
            (
                record.get("session_key"),
                record.get("meeting_key"),
                record.get("driver_number"),
                record.get("lap_number"),
                record.get("lap_duration"),
                record.get("duration_sector_1"),
                record.get("duration_sector_2"),
                record.get("duration_sector_3"),
                record.get("i1_speed"),
                record.get("i2_speed"),
                record.get("st_speed")
            )
        )

    connection.commit()
    cursor.close()
    connection.close()

def load_race_results_to_postgres():
    records = read_json_file('/opt/airflow/data/cleaned_data/race_results_cleaned.json')

    connection = connect_to_postgres()
    cursor = connection.cursor()

    drop_table_query = """
    DROP TABLE IF EXISTS fact_race_results CASCADE;
    """

    create_table_query = """
    CREATE TABLE IF NOT EXISTS fact_race_results (
        id SERIAL PRIMARY KEY,
        session_key INT,
        meeting_key INT,
        driver_number INT,
        position INT,
        duration TEXT,
        gap_to_leader TEXT,
        number_of_laps INT,
        dnf BOOLEAN,
        dns BOOLEAN,
        dsq BOOLEAN,
        CONSTRAINT unique_race_result UNIQUE (session_key, driver_number),
        CONSTRAINT fk_driver FOREIGN KEY (driver_number) REFERENCES dim_drivers(driver_number)
    );
    """

    cursor.execute(drop_table_query)
    cursor.execute(create_table_query)

    insert_query = """
    INSERT INTO fact_race_results (
        session_key,
        meeting_key,
        driver_number,
        position,
        duration,
        gap_to_leader,
        number_of_laps,
        dnf,
        dns,
        dsq
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """

    for record in records:
        cursor.execute(
            insert_query,
            (
                record.get("session_key"),
                record.get("meeting_key"),
                record.get("driver_number"),
                record.get("position"),
                str(record.get("duration")),
                str(record.get("gap_to_leader")),
                record.get("number_of_laps"),
                record.get("dnf"),
                record.get("dns"),
                record.get("dsq")
            )
        )

    connection.commit()
    cursor.close()
    connection.close()

def load_weather_to_postgres():
    records = read_json_file('/opt/airflow/data/cleaned_data/weather_cleaned.json')

    connections = connect_to_postgres()
    cursors = connections.cursor()

    create_table_query = """
    CREATE TABLE IF NOT EXISTS fact_weather (
        id SERIAL PRIMARY KEY,
        session_key INT,
        meeting_key INT,
        date TIMESTAMPTZ,
        air_temperature DOUBLE PRECISION,
        track_temperature DOUBLE PRECISION,
        humidity DOUBLE PRECISION,
        pressure DOUBLE PRECISION,
        rainfall FLOAT,
        wind_direction INT,
        wind_speed DOUBLE PRECISION
    );
    """

    cursors.execute(create_table_query)

    insert_query = """
    INSERT INTO fact_weather (
        session_key,
        meeting_key,
        date,
        air_temperature,
        track_temperature,
        humidity,
        pressure,
        rainfall,
        wind_direction,
        wind_speed
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """

    for record in records:
        cursors.execute(
            insert_query,
            (
                record.get("session_key"),
                record.get("meeting_key"),
                record.get("date"),
                record.get("air_temperature"),
                record.get("track_temperature"),
                record.get("humidity"),
                record.get("pressure"),
                record.get("rainfall"),
                record.get("wind_direction"),
                record.get("wind_speed")
            )
        )
    
    connections.commit()
    cursors.close()
    connections.close()

def load_stints_to_postgres():
    records = read_json_file('/opt/airflow/data/cleaned_data/stints_cleaned.json')

    connection = connect_to_postgres()
    cursor = connection.cursor()

    drop_table_query = """
    DROP TABLE IF EXISTS fact_stints CASCADE;
    """

    create_table_query = """
    CREATE TABLE IF NOT EXISTS fact_stints (
        id SERIAL PRIMARY KEY,
        session_key INT,
        meeting_key INT,
        driver_number INT,
        stint_number INT,
        compound TEXT,
        lap_start INT,
        lap_end INT,
        tyre_age_at_start INT,
        CONSTRAINT unique_stint UNIQUE (session_key, driver_number, stint_number),
        CONSTRAINT fk_driver FOREIGN KEY (driver_number) REFERENCES dim_drivers(driver_number)
    );
    """

    cursor.execute(drop_table_query)
    cursor.execute(create_table_query)

    insert_query = """
    INSERT INTO fact_stints (
        session_key,
        meeting_key,
        driver_number,
        stint_number,
        compound,
        lap_start,
        lap_end,
        tyre_age_at_start
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
    """

    for record in records:
        cursor.execute(
            insert_query,
            (
                record.get("session_key"),
                record.get("meeting_key"),
                record.get("driver_number"),
                record.get("stint_number"),
                record.get("compound"),
                record.get("lap_start"),
                record.get("lap_end"),
                record.get("tyre_age_at_start")
            )
        )

    connection.commit()
    cursor.close()
    connection.close()
    
    

with DAG(
    dag_id='extract_f1_session',
    default_args=default_args,
    description='Extracting and transforming OpenF1 data',
    start_date=datetime(2026, 4, 22),
    schedule=None,
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_f1_session',
        python_callable=extract_f1_session
    )

    transform_driver_task = PythonOperator(
        task_id='transform_driver',
        python_callable=transform_driver
    )

    transform_qualifying_result_task = PythonOperator(
        task_id='transform_qualifying_result',
        python_callable=transform_qualifying_result
    )

    transform_race_result_task = PythonOperator(
        task_id='transform_race_result',
        python_callable=transform_race_result
    )

    transform_race_laps_task = PythonOperator(
        task_id='transform_race_laps',
        python_callable=transform_race_laps
    )

    transform_stints_task = PythonOperator(
        task_id='transform_stints',
        python_callable=transform_stints
    )

    transform_weather_task = PythonOperator(
        task_id='transform_weather',
        python_callable=transform_weather
    )

    load_drivers_task = PythonOperator(
        task_id = 'load_drivers',
        python_callable = load_drivers_to_postgres
    )

    load_quali_results_task = PythonOperator(
        task_id = 'load_quali_results',
        python_callable = load_quali_results_to_postgres
    )

    load_race_laps_task = PythonOperator(
        task_id = 'load_race_laps',
        python_callable = load_race_laps_to_postgres
    )

    load_race_results_task = PythonOperator(
        task_id = 'load_race_results',
        python_callable = load_race_results_to_postgres
    )

    load_weather_task = PythonOperator(
        task_id = 'load_weather',
        python_callable = load_weather_to_postgres
    )

    load_stints_task = PythonOperator(
        task_id = 'load_stints',
        python_callable = load_stints_to_postgres
    )

    extract_task >> [
        transform_driver_task,
        transform_qualifying_result_task,
        transform_race_result_task,
        transform_race_laps_task,
        transform_stints_task,
        transform_weather_task
    ]

    transform_driver_task >> load_drivers_task

    load_drivers_task >> [
        load_quali_results_task,
        load_race_results_task,
        load_race_laps_task,
        load_stints_task
    ]

    transform_weather_task >> load_weather_task

