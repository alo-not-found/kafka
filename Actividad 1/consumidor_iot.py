"""consumidor_iot.py
Lee lecturas del topic 'telemetria-iot', las enriquece con los metadatos
del sensor (ubicación y responsable) y un timestamp de recepción, y guarda
el documento resultante en MongoDB (colección 'telemetria_enriquecida').
"""
import json
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "telemetria-iot"
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "invernadero"
COLLECTION_NAME = "telemetria_enriquecida"

# Tabla de metadatos de los sensores
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    group_id="grupo-enriquecimiento-iot",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

mongo = MongoClient(MONGO_URI)
coleccion = mongo[DB_NAME][COLLECTION_NAME]


def enriquecer(lectura):
    """Une la lectura bruta con los metadatos del sensor y añade el timestamp."""
    meta = sensores_info.get(lectura["sensor_id"], {})
    return {
        "sensor_id": lectura["sensor_id"],
        "temperatura": lectura["temperatura"],
        "ubicacion": meta.get("ubicacion", "Desconocida"),
        "responsable": meta.get("responsable", "Desconocido"),
        "timestamp": datetime.now().isoformat(),
    }


if __name__ == "__main__":
    print(f"Escuchando el topic '{TOPIC}'. Ctrl+C para detener.")
    try:
        for mensaje in consumer:
            documento = enriquecer(mensaje.value)
            coleccion.insert_one(documento)
            documento.pop("_id", None)  # insert_one añade _id al dict; no lo mostramos
            print(f"Guardado: {documento}")
    except KeyboardInterrupt:
        print("\nConsumidor detenido.")
    finally:
        consumer.close()
        mongo.close()