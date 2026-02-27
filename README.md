# **Real-Time Weather Data Pipeline**

I am currently studying Data Science undergraduate in Universidad Politecnica de Valencia. This is a personal side project that I did in my free time. I have a deep interest in building Data Engineering system and ensuring constant output of quality data to downstream users.


## **Description**
An end-to-end data engineering pipeline that ingests weather data from the OpenWeather API, stores it in a MinIO S3-compatible data lake, and processes it through Bronze, Silver, and Gold layers using PySpark and Apache Iceberg.

## **Architecture Overview**
* Ingestion (Bronze): A Python producer fetches raw JSON data from OpenWeather and streams it to MinIO.

* Processing (Silver): PySpark cleans the raw JSON, flattens nested structures, and writes it into Apache Iceberg tables.

* Aggregation (Gold): PySpark performs windowed aggregations and business logic (e.g., daily temperature stats) for downstream analytics.

* Storage: MinIO serves as the unified S3-compatible storage layer.

## **Tech Stack**
* Language: Python 3.10

* Processing: Apache Spark 3.5.0

* Table Format: Apache Iceberg

* Storage: MinIO (S3-compatible)

* Containerization: Docker & Docker Compose

## **Project Structure**
```text
.
├── README.md
├── docker-compose.yml
├── producer
│   ├── Dockerfile
│   ├── requirements.txt
│   └── weather_producer.py
├── spark
│   ├── weather_cleaning.py
│   └── weather_gold.py
└── storage
    ├── weather-bronze
    │   └── Valencia
    ├── weather-gold
    │   └── warehouse
    │       └── weather
    │           └── daily_stats
    │               ├── data
    │               └── metadata
    └── weather-silver
        └── warehouse
            └── weather
                ├── current
                │   ├── data
                │   └── metadata
                ├── daily
                │   ├── data
                │   └── metadata
                ├── hourly
                │   ├── data
                │   └── metadata
                └── minutely
                    ├── data
                    └── metadata
```


## **Setup & Installation**

1. Prerequisites

* Docker and Docker Compose installed.
* An OpenWeather API Key.

2. Environment Configuration

Create a .env file in the root directory and add your credentials:
```Bash
OPENWEATHER_API_KEY=your_api_key_here
MINIO_ROOT_USER=admin
MINIO_ROOT_PASSWORD=password
```


3. Run the Pipeline
```bash
docker compose up --build
```

## **Data Layers**

| Layer | Format |  Description |
|------|-------------|------------------------------------------------------------------------|
| Bronze | JSON | Raw, unaltered data directly from the API. |
| Silver | Iceberg | Cleaned, typed, and flattened tables (Current, Hourly, Daily). |
| Gold | Iceberg | Aggregated insights (Daily averages, Min/Max per city). |


## **Gold Layer Data Example**
```text
 GOLD LAYER SUCCESS: Daily stats summarized.
weather_gold     | +-----------+-------------+----------+------------------+------------------+---------------------+
weather_gold     | |report_date|     timezone|avg_temp_c|        max_temp_c|        min_temp_c|predominant_condition|
weather_gold     | +-----------+-------------+----------+------------------+------------------+---------------------+
weather_gold     | | 2026-02-19|Europe/Madrid|     14.64| 19.77000000000004|11.020000000000039|            clear sky|
weather_gold     | | 2026-02-20|Europe/Madrid|      11.7|             17.25| 7.640000000000043|            clear sky|
weather_gold     | | 2026-02-21|Europe/Madrid|     11.95|15.080000000000041|7.8700000000000045|            clear sky|
weather_gold     | | 2026-02-22|Europe/Madrid|     12.71|16.200000000000045| 9.939999999999998|            clear sky|
weather_gold     | | 2026-02-23|Europe/Madrid|     14.94|21.870000000000005|12.370000000000005|            clear sky|
weather_gold     | | 2026-02-24|Europe/Madrid|     14.78|20.879999999999995|11.810000000000002|     scattered clouds|
weather_gold     | | 2026-02-25|Europe/Madrid|      13.9| 16.79000000000002|11.629999999999995|     scattered clouds|
weather_gold     | | 2026-02-26|Europe/Madrid|     12.51|15.870000000000005|10.939999999999998|            clear sky|
weather_gold     | | 2026-02-27|Europe/Madrid|      12.6|15.510000000000048|10.220000000000027|            clear sky|
weather_gold     | | 2026-02-28|Europe/Madrid|     12.93|15.170000000000016|11.180000000000007|      overcast clouds|
weather_gold     | +-----------+-------------+----------+------------------+------------------+---------------------+
```

## **Access to Minio**

After running, open your browser:
```bash
http://localhost:9001
```




## **Future Improvements**


* Integrate Apache Airflow for workflow orchestration.

* Connect a BI tool like Grafana to the Gold layer.

* Migrate to AWS with AWS ECS
  * MinIO -> AWS S3
  * Docker Spark -> EMR Serverless/ AWS Glue
  * Manual catalog -> AWS Glue Data Catalog
  * .env File -> AWS Secrets Manager
  * Orchestration -> AWS Step Functions

## **Author**

Jiale Mao



## **License**
This project is licensed under the **MIT License** - see the [LICENSE](LICENSE) file for details.
