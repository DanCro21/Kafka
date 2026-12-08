from datetime import datetime
import json
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_NAME = "telemetria-iot"

# Tabla de metadatos de cada sensor
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

# Conexión a MongoDB
mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["kafka_practica"]
coleccion = db["telemetria_enriquecida"]

consumer = KafkaConsumer(
    TOPIC_NAME,
    group_id="grupo-enriquecimiento-iot",
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"Escuchando '{TOPIC_NAME}' y guardando en MongoDB (telemetria_enriquecida)...")

try:
    for mensaje in consumer:
        dato_bruto = mensaje.value
        sensor_id = dato_bruto.get("sensor_id")
        meta = sensores_info.get(
            sensor_id, {"ubicacion": "Desconocida", "responsable": "Sin asignar"}
        )

        documento_enriquecido = {
            "sensor_id": sensor_id,
            "temperatura": dato_bruto.get("temperatura"),
            "ubicacion": meta["ubicacion"],
            "responsable": meta["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }

        coleccion.insert_one(documento_enriquecido.copy())
        print(f"Guardado en MongoDB: {documento_enriquecido}")
except KeyboardInterrupt:
    print("\nConsumidor IoT detenido.")
finally:
    consumer.close()
    mongo_client.close()
