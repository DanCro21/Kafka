import json
import random
import time
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "telemetria-iot"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Iniciando productor IoT en topic '{TOPIC_NAME}'... (Ctrl+C para detener)")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15.0, 38.0), 1),
        }
        producer.send(TOPIC_NAME, value=mensaje)
        producer.flush()
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nProductor IoT detenido.")
finally:
    producer.close()
