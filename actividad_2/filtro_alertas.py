import json
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL_TEMPERATURA = 30.0

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    group_id="grupo-filtro-alertas",
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Filtrando '{TOPIC_ENTRADA}' -> '{TOPIC_SALIDA}' (temperatura > {UMBRAL_TEMPERATURA}°C)...")

try:
    for mensaje in consumer:
        evento = mensaje.value
        temp = float(evento.get("temperatura", 0))

        if temp > UMBRAL_TEMPERATURA:
            producer.send(TOPIC_SALIDA, value=evento)
            producer.flush()
            print(f"[ALERTA > 30°C] Reenviado a '{TOPIC_SALIDA}': {evento}")
        else:
            print(f"[OK <= 30°C] Descartado: {evento}")
except KeyboardInterrupt:
    print("\nFiltro de alertas detenido.")
finally:
    consumer.close()
    producer.close()
