"""productor_sensor.py
Envía al topic 'telemetria-bruta' una lectura por segundo con
sensor_id, temperatura (15-38 ºC) y timestamp.
"""
import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "telemetria-bruta"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def generar_lectura():
    return {
        "sensor_id": f"S-{random.randint(1, 4):02d}",
        "temperatura": round(random.uniform(15, 38), 1),
        "timestamp": datetime.now().isoformat(),
    }


if __name__ == "__main__":
    print(f"Enviando telemetría al topic '{TOPIC}' cada segundo. Ctrl+C para detener.")
    try:
        while True:
            lectura = generar_lectura()
            producer.send(TOPIC, value=lectura)
            producer.flush()
            print(f"Enviado: {lectura}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nProductor detenido.")
    finally:
        producer.close()
