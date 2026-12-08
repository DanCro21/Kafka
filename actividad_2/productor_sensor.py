from datetime import datetime
import json
import random
import time
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "telemetria-bruta"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Iniciando productor de sensores en '{TOPIC_NAME}'... (Ctrl+C para detener)")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15.0, 38.0), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        producer.send(TOPIC_NAME, value=mensaje)
        producer.flush()
        print(f"[BRUTA] Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nProductor de sensores detenido.")
finally:
    producer.close()
