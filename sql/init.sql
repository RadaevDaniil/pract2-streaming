CREATE TABLE IF NOT EXISTS iot_clean (
  device_id   TEXT,
  event_id    TEXT,
  event_time  TIMESTAMP(3),
  temperature DOUBLE PRECISION,
  status      TEXT,
  PRIMARY KEY (device_id, event_id)
);

CREATE TABLE IF NOT EXISTS iot_daily (
  day         DATE,
  device_id   TEXT,
  avg_temp    DOUBLE PRECISION,
  events_cnt  BIGINT,
  PRIMARY KEY (day, device_id)
);
