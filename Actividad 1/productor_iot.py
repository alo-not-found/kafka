"""productor_iot.py
Simula un sensor IoT de invernadero: cada 2 segundos envía al topic
'telemetria-iot' solo el ID del sensor y la temperatura bruta.
"""
import json
import random
import time

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "telemetria-iot"
INTERVALO_SEGUNDOS = 2

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def generar_lectura():
    return {
        "sensor_id": f"S-{random.randint(1, 4):02d}",  # S-01 ... S-04
        "temperatura": round(random.uniform(15, 38), 1),
    }


if __name__ == "__main__":
    print(f"Enviando datos al topic '{TOPIC}' cada {INTERVALO_SEGUNDOS}s. Ctrl+C para detener.")
    try:
        while True:
            lectura = generar_lectura()
            producer.send(TOPIC, value=lectura)
            producer.flush()
            print(f"Enviado: {lectura}")
            time.sleep(INTERVALO_SEGUNDOS)
    except KeyboardInterrupt:
        print("\nProductor detenido.")
    finally:
        producer.close()