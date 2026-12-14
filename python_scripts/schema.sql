CREATE TABLE IF NOT EXISTS weather_records (
    id INT AUTO_INCREMENT PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    temperature DECIMAL(5,2),
    humidity INT,
    precipitation DECIMAL(6,2),
    weather_code INT,
    wind_speed DECIMAL(6,2),
    recorded_at DATETIME,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    kafka_topic VARCHAR(255),
    kafka_partition INT,
    kafka_offset BIGINT,
    UNIQUE KEY uq_weather_kafka_message (kafka_topic, kafka_partition, kafka_offset)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS weather_rejections (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    kafka_topic VARCHAR(255) NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    reason VARCHAR(255) NOT NULL,
    payload MEDIUMBLOB,
    rejected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uq_rejected_message (kafka_topic, kafka_partition, kafka_offset)
) ENGINE=InnoDB;
