"""spark_conteo.py
Lee el topic 'alertas-criticas' con Spark Structured Streaming y muestra
en consola, cada 5 segundos, cuántas alertas ha generado cada sensor.
"""
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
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
    .appName("ConteoAlertasPorSensor")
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

# 2. Deserializar el campo value (bytes -> string -> columnas del JSON)
alertas = (
    crudo
    .selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
)

# 3. Conteo acumulado de alertas por sensor
conteo = alertas.groupBy("sensor_id").count()

# 4. Salida a consola cada 5 segundos
consulta = (
    conteo.writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", False)
    .trigger(processingTime="5 seconds")
    .start()
)

consulta.awaitTermination()