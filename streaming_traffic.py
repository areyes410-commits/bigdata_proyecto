from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType, TimestampType

# Crear sesión Spark con soporte para Kafka
spark = SparkSession.builder \
    .appName("TrafficStreamingApp") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Definir la estructura de los datos
schema = StructType() \
    .add("date_time", StringType()) \
    .add("temp", DoubleType()) \
    .add("rain_1h", DoubleType()) \
    .add("clouds_all", IntegerType()) \
    .add("weather_main", StringType()) \
    .add("traffic_volume", IntegerType())

# Leer el stream desde Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "traffic") \
    .load()

# Convertir los datos de Kafka (clave/valor) a texto
traffic_data = df.selectExpr("CAST(value AS STRING)")

# Parsear JSON
traffic_json = traffic_data.select(from_json(col("value"), schema).alias("data")).select("data.*")

# Mostrar resultados en consola en tiempo real
query = traffic_json.writeStream \
    .outputMode("append") \
    .format("csv") \
    .option("path", "/home/vboxuser/bigdata_proyecto/resultados") \
    .option("checkpointLocation", "/home/vboxuser/bigdata_proyecto/checkpoint") \
    .start()

query.awaitTermination()

