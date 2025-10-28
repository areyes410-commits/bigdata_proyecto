from kafka import KafkaProducer
import pandas as pd
import time
import json

# Cargar los datos del CSV (ajusta la ruta si está en otra carpeta)
df = pd.read_csv("datos/Metro_Interstate_Traffic_Volume.csv")

# Crear productor Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Enviar los datos fila por fila simulando streaming
for index, row in df.iterrows():
    data = {
        "date_time": str(row["date_time"]),
        "temp": row["temp"],
        "rain_1h": row["rain_1h"],
        "snow_1h": row["snow_1h"],
        "clouds_all": row["clouds_all"],
        "traffic_volume": row["traffic_volume"]
    }

    producer.send('traffic', value=data)
    print(f"Enviado a Kafka: {data}")
    time.sleep(1)  # 1 segundo entre mensajes

producer.flush()
