# Running and troubleshooting the pipeline

Use Bash in the project folder. On the original Windows installation, open Ubuntu and run `cd /mnt/d/airflow`. The Docker services share the `airflow_default` network.

## Inspect a run

In [Airflow](http://localhost:8080), open **weather_pipeline**, choose a run and select a task to read its logs. The producer returns a Kafka receipt, the consumer returns counts and the monitor returns a delivery summary. These are also visible as Airflow XCom values. Use the run ID and attempt number when comparing logs. A retry can report zero inserts after an earlier attempt saved the row.

**Recorded example, 14 December 2026**  
The manual run that started at 06:06:45 UTC processed the 06:00 UTC Coimbatore observation. Kafka acknowledged partition 0, offset 8. The consumer inserted one record with no duplicates or rejections. The monitor matched the stored fields and reported eight tracked rows and zero rejections in the previous 24 hours. This example used the original running containers.

### Database report

The consumer creates the two tables if needed on its first run. To view the report from the project root, copy the SQL file into the MySQL container and open the client. Enter the existing MySQL password when prompted. On a new checkout the generated password is in `config/weather_mysql_password`.

```bash
docker cp sql/monitor.sql mysql:/tmp/weather-monitor.sql
docker exec -it mysql mysql -u root -p weather_db
```

At the MySQL prompt, run the following command.

```sql
SOURCE /tmp/weather-monitor.sql;
```

The report shows data freshness, hourly volume, distinct observations, recent rows and rejection reasons. It excludes untracked rows from early development when counting tracked messages. The monitor's rolling totals count all tracked rows including any old sample messages saved in that window. All database times in the report are UTC.

| Connection | Address |
| --- | --- |
| Airflow UI | `http://localhost:8080` |
| MySQL from the Windows host | `127.0.0.1:3307`, database `weather_db` |
| MySQL from the Airflow worker | `mysql:3306` |
| Kafka from Docker | `kafka:9092`, topic `weather-data` |

### Inspect the services and consumer lag

```bash
docker compose --profile broker ps
docker ps -a --filter name=kafka
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --group weather-mysql-consumer --describe
```

A consumer without active members between runs is expected. A growing lag means the group has outstanding messages. The consumer stops after reaching the target offset, ten seconds of inactivity or roughly 100 seconds of processing. If it has not saved the target, the task fails and Airflow retries it.

## Failure recovery

| Symptom | What to check |
| --- | --- |
| Producer fails before publishing | Look for HTTP errors, missing fields, out-of-range values or an old observation. Check internet access and the host clock. |
| Kafka connection timeout | Check `docker logs --tail 60 kafka`. The broker must advertise `kafka:9092` on `airflow_default`. Use `bash scripts/start.sh` to start the original broker and services. |
| MySQL rejects a login | Confirm that the local password file matches the password used when the MySQL volume was initialized. Changing the file alone does not rotate that password. |
| Consumer sees invalid JSON | Inspect `weather_rejections` by topic, partition and offset. Correct the source and publish corrected data as a new message. |
| Published offset missing | Inspect group lag, rejections and the producer receipt. Clear the failed consumer and its downstream monitor in Airflow after resolving the cause. |
| Monitor reports mismatched fields | Compare the exact Kafka key with the stored row. Check for a recreated topic with reused offsets. Preserve the database and investigate before publishing more events. |
| Stale or empty report | Check Docker, the unpaused DAG, the latest successful run and the API timestamp. Start a fresh run if the original receipt is over two hours old. |

Airflow starts retries with a one-minute delay and exponential backoff capped at five minutes. Errors propagate to Airflow with their traceback. Rejections are logged as warnings. The current publication must arrive intact for the monitor to succeed. A stopped Airflow installation cannot report its own outage.

## Preserve state

- Keep `.env` and `config/weather_mysql_password` private and backed up together with the Docker volumes. New settings are generated only when both files are absent. Restore missing files before starting an existing database.
- The original installation uses a standalone Kafka container. Keep it in place. The optional `broker` profile gives new installations a named volume. Avoid recreating a topic under the same name while retaining old database offsets.
- For a temporary shutdown, use `docker compose --profile broker stop`. Stop the separate original broker with `docker stop kafka` if needed. Restart from the same folder with `bash scripts/start.sh`.
- If an unrelated container already owns the name `kafka` or `mysql`, use a separate Docker environment. The startup script assumes a standalone broker named `kafka` is the original project broker.
- A legacy database needs the three tracking columns and the unique index defined in [schema.sql](../python_scripts/schema.sql). The original project already has them. The consumer stops if the unique key is missing. Review legacy duplicates before applying any schema migration.

## Sharing on GitHub

Share the source package or the tracked files listed in the [README](../README.md). Review `git status --short` before committing. The ignore rules exclude local settings, log files, generated Airflow configuration and editor integrations. Do not upload an archive of the entire working directory.
