"""filtro_alertas.py
Consume de 'telemetria-bruta' y re-publica en 'alertas-criticas' solo los
mensajes con temperatura > 30 ºC. El resto se descarta.
"""
import json

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL = 30

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    group_id="grupo-filtro-alertas",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

if __name__ == "__main__":
    print(f"Filtrando '{TOPIC_ENTRADA}' -> '{TOPIC_SALIDA}' (temperatura > {UMBRAL}). Ctrl+C para detener.")
    try:
        for mensaje in consumer:
            lectura = mensaje.value
            if lectura["temperatura"] > UMBRAL:
                producer.send(TOPIC_SALIDA, value=lectura)
                producer.flush()
                print(f"ALERTA reenviada: {lectura}")
            else:
                print(f"Descartado ({lectura['temperatura']} ºC)")
    except KeyboardInterrupt:
        print("\nFiltro detenido.")
    finally:
        consumer.close()
        producer.close()