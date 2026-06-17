# Formula 1 Monaco Race Analytics ETL Pipeline

## Project Overview

This project is a data engineering pipeline built to extract, transform, and load Formula 1 racing data for the Monaco Grand Prix using the OpenF1 API. The pipeline collects race-related data such as drivers, qualifying results, race results, lap times, tyre stints, and weather information.

The goal of this project is to demonstrate a complete ETL workflow using Apache Airflow, Docker, Python, PostgreSQL, and SQL reporting views. The final processed data is stored in PostgreSQL and organized into analytics-ready tables and views for reporting and analysis.

---

## Project Objective

The main objective of this project is to build a structured data pipeline that can:

* Extract Formula 1 racing data from a public API
* Store raw API responses as JSON files
* Transform raw data into cleaned datasets
* Load cleaned data into PostgreSQL tables
* Design fact and dimension tables for reporting
* Create SQL views for race analysis
* Demonstrate workflow orchestration using Apache Airflow

---

## Tech Stack

* Python
* Apache Airflow
* Docker
* PostgreSQL
* DBeaver
* OpenF1 API
* SQL
* JSON

---

## Data Source

The data is extracted from the OpenF1 API.

OpenF1 provides Formula 1 data such as:

* Sessions
* Drivers
* Race results
* Qualifying results
* Lap times
* Weather data
* Tyre stint data

For this project, the pipeline focuses on the 2024 Monaco Grand Prix.

---

## Project Architecture

```text
OpenF1 API
    ↓
Apache Airflow DAG
    ↓
Raw JSON Files
    ↓
Python Transformation Functions
    ↓
Processed JSON Files
    ↓
PostgreSQL Tables
    ↓
SQL Views for Analysis
```

---

## ETL Pipeline Workflow

### 1. Extract

The extraction process uses Python requests to fetch data from the OpenF1 API.

The pipeline extracts:

* Driver data
* Qualifying results
* Race results
* Race lap data
* Weather data
* Tyre stint data

The extracted API responses are saved as raw JSON files.

---

### 2. Transform

The transformation process cleans and restructures the raw JSON files.

The transformation step prepares the data by:

* Selecting useful fields
* Removing unnecessary fields
* Standardizing column names
* Handling missing values
* Preparing data for PostgreSQL loading
* Creating processed JSON files

---

### 3. Load

The load process inserts the cleaned data into PostgreSQL tables.

The PostgreSQL database contains both dimension and fact tables.

---

## Database Design

### Dimension Table

#### dim_drivers

Stores driver-related information.

Main fields:

* driver_number
* full_name
* broadcast_name
* team_name
* country_code
* meeting_key
* session_key

---

### Fact Tables

#### fact_qualifying_results

Stores qualifying session results.

Main fields:

* position
* driver_number
* duration
* gap_to_leader
* dnf
* dns
* dsq
* meeting_key
* session_key

---

#### fact_race_results

Stores final race results.

Main fields:

* position
* driver_number
* duration
* gap_to_leader
* number_of_laps
* dnf
* dns
* dsq
* meeting_key
* session_key

---

#### fact_race_laps

Stores lap-by-lap race data.

Main fields:

* driver_number
* lap_number
* lap_duration
* sector times
* speed trap values
* date_start
* meeting_key
* session_key

---

#### fact_stints

Stores tyre stint strategy data.

Main fields:

* driver_number
* stint_number
* compound
* lap_start
* lap_end
* tyre_age_at_start
* meeting_key
* session_key

---

#### fact_weather

Stores race session weather conditions.

Main fields:

* air_temperature
* track_temperature
* humidity
* pressure
* rainfall
* wind_direction
* wind_speed
* meeting_key
* session_key

---

## SQL Reporting Views

SQL views were created to make the data easier to analyze.

Examples of reporting views include:

* Race overview view
* Qualifying results view
* Driver pace summary view
* Lap-by-lap race pace view
* Lap times with tyre compound view
* Tyre compound performance view
* Team performance view
* Driver summary view
* Position change view

These views combine multiple tables and simplify reporting queries.

---

## Key Analysis Areas

This project supports analysis for:

* Final race classification
* Qualifying vs race performance
* Driver race pace
* Fastest lap comparison
* Lap time consistency
* Team performance
* Tyre compound performance
* Position gained or lost from qualifying to race
* Race strategy comparison

---

## Airflow DAG

The project uses an Apache Airflow DAG to orchestrate the full ETL workflow.

The DAG includes tasks for:

* Extracting data from the OpenF1 API
* Transforming raw JSON files
* Loading processed data into PostgreSQL tables

The DAG ensures that each step runs in the correct order and makes the pipeline repeatable.

---

## Project Folder Structure

```text
f1-monaco-airflow-etl-pipeline/
│
├── dags/
│   └── f1_session_pipeline.py
│
├── data/
│   ├── raw_data/
│   └── processed_data/
│
├── logs/
│
├── plugins/
│
├── docker-compose.yaml
├── requirements.txt
├── README.md
└── .gitignore
```

---

## How to Run the Project

### 1. Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/f1-monaco-airflow-etl-pipeline.git
```

### 2. Move Into the Project Folder

```bash
cd f1-monaco-airflow-etl-pipeline
```

### 3. Start Docker Containers

```bash
docker compose up -d
```

### 4. Open Airflow

Open Airflow in your browser:

```text
http://localhost:8080
```

### 5. Trigger the DAG

In the Airflow UI, trigger the DAG:

```text
extract_f1_session
```

### 6. Check PostgreSQL Data

Use DBeaver or another PostgreSQL client to verify that the data has been loaded into the database tables.

---

## Sample SQL Queries

Check race results:

```sql
SELECT *
FROM fact_race_results
LIMIT 10;
```

Check driver details:

```sql
SELECT *
FROM dim_drivers
LIMIT 10;
```

Check race overview view:

```sql
SELECT *
FROM vw_monaco_race_overview
LIMIT 10;
```

Check driver pace summary:

```sql
SELECT *
FROM vw_monaco_driver_pace_summary
LIMIT 10;
```

---

## Skills Demonstrated

This project demonstrates skills in:

* Data engineering
* ETL pipeline development
* API data extraction
* JSON data processing
* Apache Airflow orchestration
* Docker-based development
* PostgreSQL database design
* Fact and dimension modeling
* SQL view creation
* Data cleaning and transformation
* Workflow debugging and troubleshooting

---

## Future Improvements

Possible future improvements include:

* Add support for multiple races
* Add support for full-season analysis
* Automate race selection by year and country
* Add data quality checks before loading
* Add logging and error monitoring
* Add unit tests for transformation functions
* Improve database schema with additional dimension tables
* Schedule the DAG to run automatically

---

## Project Summary

This project builds a complete Formula 1 Monaco Grand Prix ETL pipeline using Apache Airflow, Docker, Python, PostgreSQL, and SQL. It extracts race data from the OpenF1 API, transforms raw JSON data into cleaned datasets, loads the data into PostgreSQL, and creates SQL views for analysis.

The project demonstrates practical data engineering concepts including API extraction, workflow orchestration, data modeling, database loading, and SQL-based reporting preparation.
