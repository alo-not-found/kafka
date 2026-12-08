"""consumidor_mongodb.py
Lee exclusivamente de 'alertas-criticas' e inserta cada mensaje en
MongoDB, colección 'alertas_temperatura'.
"""
import json

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "alertas-criticas"
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "invernadero"
COLLECTION_NAME = "alertas_temperatura"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    group_id="grupo-consumidor-mongodb",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

mongo = MongoClient(MONGO_URI)
coleccion = mongo[DB_NAME][COLLECTION_NAME]

if __name__ == "__main__":
    print(f"Escuchando '{TOPIC}' y guardando en {DB_NAME}.{COLLECTION_NAME}. Ctrl+C para detener.")
    try:
        for mensaje in consumer:
            documento = mensaje.value
            coleccion.insert_one(documento)
            documento.pop("_id", None)
            print(f"Guardado en MongoDB: {documento}")
    except KeyboardInterrupt:
        print("\nConsumidor detenido.")
    finally:
        consumer.close()
        mongo.close()
