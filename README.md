# Kafka: pipelines de datos IoT

Prácticas de Manejo Masivo de Datos con Apache Kafka, MongoDB y Spark Structured Streaming. El escenario es una red de sensores de un invernadero que envía temperaturas.

## Requisitos

- Java 17 o superior
- Apache Kafka (modo KRaft) en `localhost:9092`
- MongoDB en `localhost:27017`
- Python 3 con las dependencias:

```bash
pip install kafka-python-ng pymongo pyspark
```

## Estructura

```
actividad1/
  productor_iot.py
  consumidor_iot.py
actividad2/
  productor_sensor.py
  filtro_alertas.py
  consumidor_mongodb.py
  ver_alertas.py
actividad3/
  spark_conteo.py
  spark_ventana.py
```

## Actividad 1: enriquecimiento de datos en vuelo

| Script | Qué hace |
|---|---|
| `productor_iot.py` | Cada 2 segundos envía al topic `telemetria-iot` un JSON con `sensor_id` (S-01 a S-04) y `temperatura` (15 a 38 ºC). |
| `consumidor_iot.py` | Lee `telemetria-iot`, añade `ubicacion`, `responsable` (diccionario `sensores_info`) y `timestamp`, y guarda el documento en MongoDB (`invernadero.telemetria_enriquecida`). |

## Actividad 2: pipeline de dos topics

```
productor_sensor.py -> telemetria-bruta -> filtro_alertas.py -> alertas-criticas -> consumidor_mongodb.py -> MongoDB
```

| Script | Qué hace |
|---|---|
| `productor_sensor.py` | Cada segundo envía a `telemetria-bruta` un JSON con `sensor_id`, `temperatura` (15 a 38 ºC) y `timestamp`. |
| `filtro_alertas.py` | Consume `telemetria-bruta` y re-publica en `alertas-criticas` solo los mensajes con temperatura > 30 ºC. El resto se descarta. |
| `consumidor_mongodb.py` | Lee solo `alertas-criticas` e inserta cada mensaje en MongoDB (`invernadero.alertas_temperatura`). |
| `ver_alertas.py` | Auxiliar: muestra el total de alertas guardadas y comprueba que ninguna tenga temperatura <= 30. |

## Actividad 3: análisis con Spark Structured Streaming

Ambos scripts leen el topic `alertas-criticas` (requiere el pipeline de la Actividad 2 en marcha) y eligen solos el conector de Kafka según la versión de PySpark instalada.

| Script | Qué hace |
|---|---|
| `spark_conteo.py` | Cuenta en tiempo real las alertas por sensor (`outputMode("complete")`) y las imprime en consola cada 5 segundos. |
| `spark_ventana.py` | Calcula la temperatura media por sensor con una ventana deslizante de 30 s que avanza cada 10 s, usando el timestamp del mensaje como tiempo del evento, con watermark de 30 s (`outputMode("update")`). |

## Cómo ejecutar

1. Arranca Kafka y crea los topics:

```bash
bin/kafka-topics.sh --create --topic telemetria-iot --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic telemetria-bruta --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --topic alertas-criticas --bootstrap-server localhost:9092
```

2. Arranca MongoDB.
3. Ejecuta cada actividad en terminales separadas, primero los consumidores y después el productor:

```bash
# Actividad 1
python consumidor_iot.py
python productor_iot.py

# Actividad 2
python consumidor_mongodb.py
python filtro_alertas.py
python productor_sensor.py

# Actividad 3 (con el pipeline de la Actividad 2 corriendo)
python spark_conteo.py      # o spark_ventana.py
```
