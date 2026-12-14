import json, time, uuid, random
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:29092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def now_ms():
    return int(datetime.now(timezone.utc).timestamp() * 1000)

def make_event(device_id, event_id, ts_ms, temp):
    return {
        "device_id": device_id,
        "event_id": event_id,
        "event_time": ts_ms,
        "temperature": temp,
        "status": random.choice(["OK", "WARN", "OK"]),
    }

# 1) нормальные события
for i in range(10):
    ev = make_event("dev-1", str(uuid.uuid4()), now_ms(), 20 + random.random()*5)
    producer.send("iot-events", ev)
    time.sleep(0.2)

# 2) дубль
last = make_event("dev-1", "dup-123", now_ms(), 22.0)
producer.send("iot-events", last)
producer.send("iot-events", last)
print("sent duplicate pair with event_id=dup-123")

# 3) опоздавшее событие
late = make_event("dev-1", "late-old", now_ms() - 120_000, 99.0)
producer.send("iot-events", late)
print("sent late event (2 min old)")

# 4) «почти опоздавшее»
slightly_late = make_event("dev-1", "late-ok", now_ms() - 20_000, 42.0)
producer.send("iot-events", slightly_late)
print("sent slightly late event (20 s old)")

producer.flush()
print("done")
