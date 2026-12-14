USE weather_db;
SET time_zone = '+00:00';

SELECT COUNT(*) AS tracked_messages,
       COUNT(DISTINCT city, recorded_at) AS distinct_observations,
       MAX(recorded_at) AS latest_observation_utc,
       TIMESTAMPDIFF(MINUTE, MAX(recorded_at), UTC_TIMESTAMP()) AS age_minutes,
       CASE WHEN MAX(recorded_at) BETWEEN UTC_TIMESTAMP() - INTERVAL 2 HOUR
                                       AND UTC_TIMESTAMP() + INTERVAL 5 MINUTE
            THEN 'CURRENT' ELSE 'STALE_OR_EMPTY' END AS freshness
FROM weather_records
WHERE kafka_topic = 'weather-data' AND recorded_at IS NOT NULL;

SELECT DATE_FORMAT(created_at, '%Y-%m-%d %H:00') AS hour_utc,
       COUNT(*) AS messages, COUNT(DISTINCT city, recorded_at) AS observations,
       MAX(kafka_offset) AS highest_offset
FROM weather_records
WHERE created_at >= UTC_TIMESTAMP() - INTERVAL 24 HOUR AND kafka_topic = 'weather-data'
GROUP BY hour_utc ORDER BY hour_utc DESC;

SELECT recorded_at, city, temperature, humidity, precipitation, wind_speed,
       weather_code, kafka_partition, kafka_offset, created_at
FROM weather_records WHERE kafka_topic = 'weather-data'
ORDER BY id DESC LIMIT 10;

SELECT rejected_at, kafka_partition, kafka_offset, reason
FROM weather_rejections ORDER BY id DESC LIMIT 10;
