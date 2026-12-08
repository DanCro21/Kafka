# Práctica de Apache Kafka, MongoDB y Spark Structured Streaming

Repositorio con los scripts correspondientes a las actividades prácticas de transmisión de eventos en tiempo real con Apache Kafka (modo KRaft), persistencia en MongoDB y analítica con PySpark Structured Streaming.

## Estructura del Proyecto

### Infraestructura
- `docker-compose.yml`: Despliega un broker de Apache Kafka en modo KRaft (`localhost:9092`) y una instancia de MongoDB (`localhost:27017`).
- `crear_topics.sh`: Script auxiliar para crear los topics necesarios (`telemetria-iot`, `telemetria-bruta` y `alertas-criticas`).
- `requirements.txt`: Dependencias de Python (`kafka-python-ng`, `pymongo`, `pyspark`).

### Actividad 1: Enriquecimiento de Datos en Vuelo (`actividad_1/`)
- `productor_iot.py`: Simula 4 sensores IoT (`S-01` a `S-04`) enviando cada 2 segundos su ID y una temperatura aleatoria (15 °C a 38 °C) en formato JSON al topic `telemetria-iot`.
- `consumidor_iot.py`: Lee los mensajes del topic `telemetria-iot`, los enriquece cruzando el `sensor_id` con un diccionario de metadatos (`ubicacion` y `responsable`), añade la marca de tiempo (`timestamp`) y guarda el documento resultante en la colección `telemetria_enriquecida` de MongoDB.

### Actividad 2: Pipeline de Dos Topics (`actividad_2/`)
- `productor_sensor.py`: Envía cada segundo lecturas simuladas (`sensor_id`, `temperatura` entre 15 °C y 38 °C, y `timestamp`) al topic `telemetria-bruta`.
- `filtro_alertas.py`: Actúa como consumidor del topic `telemetria-bruta` y productor hacia `alertas-criticas`, reenviando únicamente los eventos cuya temperatura supera los 30 °C y descartando el resto.
- `consumidor_mongodb.py`: Consume exclusivamente los mensajes críticos del topic `alertas-criticas` y los persiste en la colección `alertas_temperatura` de MongoDB.

### Actividad 3: Análisis con Spark Structured Streaming (`actividad_3/`)
- `spark_conteo.py`: Se conecta en tiempo real al topic `alertas-criticas` mediante PySpark Structured Streaming y muestra en consola cada 5 segundos el conteo acumulado de alertas por `sensor_id`.
- `spark_ventana.py`: Procesa el flujo de `alertas-criticas` utilizando tiempo de evento (`timestamp`), watermark de 30 segundos y ventanas deslizantes de 30 segundos (actualizadas cada 10 segundos) para calcular la temperatura media (`temp_media`) por sensor.
