# Coimbatore weather pipeline

Every hour, Apache Airflow fetches current weather for Coimbatore from Open-Meteo, sends one observation through Apache Kafka and checks the resulting MySQL row. The pipeline runs locally in Docker. It uses a short consumer task, so each Airflow run has a clear end.

```mermaid
flowchart LR
    API["Open-Meteo"] --> P
    subgraph DAG["Airflow · weather_pipeline · hourly"]
        P["publish_weather"] -->|Kafka receipt| C["consume_weather"]
        C -->|batch counts| M["monitor_weather"]
        P -. expected values .-> M
    end
    P --> K[("Kafka · weather-data")]
    K --> C
    C -->|valid| R[("MySQL · weather_records")]
    C -->|invalid| Q[("MySQL · weather_rejections")]
    R --> M
    Q --> M
```

## Start locally

Use Docker Desktop with Ubuntu integration enabled in WSL2, or Linux with Docker Compose. The startup script needs Bash, Python 3 and internet access. Run this from the project root in Ubuntu.

```bash
bash scripts/start.sh
```

1. On a fresh checkout, the script creates local credentials, starts the containers and creates the Kafka topic. The first startup can take several minutes. An existing standalone broker named `kafka` on this project is reused.
2. Open [Airflow](http://localhost:8080). For a fresh installation, use the username and password in the two `_AIRFLOW_WWW_USER_*` entries in `.env`. An existing installation keeps its login.
3. Select **weather_pipeline**. Unpause it on a new installation and choose **Trigger Dag → Single Run → Trigger** to collect an observation immediately. The hourly schedule uses UTC, so an on-time run begins at half past each hour in India.
4. Open **monitor_weather → Logs**. Find **Delivery verified** and compare its partition and offset with the producer log. For a database report, see [Operations](docs/operations.md).

The script uses the Compose project name `airflow`, the network `airflow_default`, and containers named `kafka` and `mysql`. Use one installation per Docker engine. Keep the original local settings and volumes together when upgrading.

## How a run works

| Airflow task | Responsibility | Evidence in the logs |
| --- | --- | --- |
| `publish_weather` | Fetch, validate and publish one JSON event. Wait for Kafka acknowledgement. | City, observation time, topic, partition and offset |
| `consume_weather` | Read up to the published offset, validate each event, commit to MySQL, then commit the Kafka offset. | Inserted, duplicate and rejected counts for this attempt |
| `monitor_weather` | Read the specific row back, compare all fields, check freshness and count recent records. | Delivery result and rolling 24-hour totals |

The producer passes its receipt and expected fields between tasks using Airflow XCom. Kafka carries the weather event. One DAG run can be active at a time. Failed tasks have two retries with exponential backoff and a three-minute limit per attempt.

### Data quality

| Field | Accepted input |
| --- | --- |
| City | Coimbatore |
| Temperature | −90 to 60 °C |
| Relative humidity | Integer from 0 to 100% |
| Precipitation | 0 to 9,999.99 mm |
| Wind speed | 0 to 500 km/h |
| Weather code | Integer in the supported code list in [quality.py](python_scripts/quality.py) |
| Observation time | UTC in `YYYY-MM-DDTHH:MM`, at most five minutes ahead |

These are project limits. Missing values, booleans in numeric fields and non-finite numbers fail validation. The producer and monitor require an observation no more than two hours old. The consumer accepts older valid events during recovery. Invalid API responses fail the producer before publication. Malformed Kafka events go to the rejection table with a reason and their original bytes.

### Delivery guarantees

The unique key on `(kafka_topic, kafka_partition, kafka_offset)` protects against reprocessing a Kafka message after a crash. Two separate publications can contain the same weather observation. For analysis, count distinct city and observation time pairs. The [SQL report](sql/monitor.sql) shows both counts. PostgreSQL stores Airflow metadata and Redis supports Celery. MySQL stores the weather data.

## Project files

| Path | Contents |
| --- | --- |
| [dags/weather_pipeline.py](dags/weather_pipeline.py) | Schedule, dependencies, retries and timeouts |
| [python_scripts](python_scripts/) | Producer, consumer, validation, monitoring, database schema and logging |
| [docker-compose.yaml](docker-compose.yaml) | Local services, volumes and optional Kafka profile |
| [scripts](scripts/) | First-time settings and startup |
| [docs/operations.md](docs/operations.md) | Run history, troubleshooting and recovery |
| [sql/monitor.sql](sql/monitor.sql) | Read-only queries for operators |

Weather data provided by [Open-Meteo](https://open-meteo.com/). This is a local learning project with one Kafka broker and one partition. It requires Docker and the host machine to be running. It does not send external alerts.
