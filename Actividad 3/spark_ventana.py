"""spark_ventana.py
Lee el topic 'alertas-criticas' y calcula la temperatura media por sensor
con una ventana deslizante de 30 segundos que avanza cada 10 segundos,
usando el timestamp del mensaje como tiempo del evento.
"""
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as sround, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# El conector de Kafka debe coincidir con la versión de Spark instalada:
# Spark 3.x -> Scala 2.12 | Spark 4.x -> Scala 2.13
_version = pyspark.__version__
_scala = "2.13" if int(_version.split(".")[0]) >= 4 else "2.12"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_{_scala}:{_version}"
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "alertas-criticas"

spark = (
    SparkSession.builder
    .appName("TemperaturaMediaVentana")
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

# 1. Lectura desde Kafka
crudo = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

# 2. Deserializar y convertir el timestamp del mensaje a tipo timestamp
alertas = (
    crudo
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select(
        col("d.sensor_id").alias("sensor_id"),
        col("d.temperatura").alias("temperatura"),
        to_timestamp(col("d.timestamp")).alias("event_time"),
    )
)

# 3. Watermark de 30 s + ventana de 30 s con slide de 10 s
resultado = (
    alertas
    .withWatermark("event_time", "30 seconds")
    .groupBy(
        window(col("event_time"), "30 seconds", "10 seconds"),
        col("sensor_id"),
    )
    .agg(sround(avg("temperatura"), 2).alias("temp_media"))
)

# 4. Salida a consola en modo update
consulta = (
    resultado.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", False)
    .trigger(processingTime="5 seconds")
    .start()
)

consulta.awaitTermination()