import json
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "alertas-criticas"

mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["kafka_practica"]
coleccion = db["alertas_temperatura"]

consumer = KafkaConsumer(
    TOPIC_NAME,
    group_id="grupo-persistencia-alertas",
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"Escuchando '{TOPIC_NAME}' y persistiendo en MongoDB (alertas_temperatura)...")

try:
    for mensaje in consumer:
        alerta = mensaje.value
        coleccion.insert_one(alerta.copy())
        print(f"[MONGODB] Alerta guardada: {alerta}")
except KeyboardInterrupt:
    print("\nConsumidor MongoDB detenido.")
finally:
    consumer.close()
    mongo_client.close()
