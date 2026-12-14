ADD JAR '/opt/flink/lib/jars-extra/flink-sql-connector-kafka-3.2.0-1.19.jar';
ADD JAR '/opt/flink/lib/jars-extra/flink-connector-jdbc-3.2.0-1.19.jar';
ADD JAR '/opt/flink/lib/jars-extra/postgresql-42.7.3.jar';


CREATE TABLE iot_events (
  device_id   STRING,
  event_id    STRING,
  event_time  BIGINT,
  temperature DOUBLE,
  status      STRING,
  ts AS TO_TIMESTAMP_LTZ(event_time, 3),

  WATERMARK FOR ts AS ts - INTERVAL '30' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'iot-events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'iot-group',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);


CREATE VIEW iot_dedup AS
SELECT device_id, event_id, ts, temperature, status
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY device_id, event_id ORDER BY ts) AS rn
  FROM iot_events
)
WHERE rn = 1;


CREATE TABLE iot_clean_sink (
  device_id   STRING,
  event_id    STRING,
  event_time  TIMESTAMP(3),
  temperature DOUBLE,
  status      STRING,
  PRIMARY KEY (device_id, event_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://postgres:5432/iot',
  'table-name' = 'iot_clean',
  'username' = 'iot',
  'password' = 'iot'
);


INSERT INTO iot_clean_sink
SELECT device_id, event_id, ts, temperature, status FROM iot_dedup;