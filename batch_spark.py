from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, hour, dayofweek

# Crear la sesión de Spark
spark = SparkSession.builder \
    .appName("MetroTrafficBatchProcessing") \
    .getOrCreate()

# Ruta del archivo CSV
file_path = "/home/vboxuser/bigdata_proyecto/datos/Metro_Interstate_Traffic_Volume.csv"

# Cargar el dataset
df = spark.read.csv(file_path, header=True, inferSchema=True)

# Mostrar esquema (columnas y tipos)
print("=== Esquema del dataset ===")
df.printSchema()

# Limpiar datos: eliminar filas con valores nulos
df_clean = df.na.drop()

# Agregar columnas de hora y día
df_clean = df_clean.withColumn("hour", hour(col("date_time")))
df_clean = df_clean.withColumn("day_of_week", dayofweek(col("date_time")))

# Análisis simple: tráfico promedio por hora
traffic_by_hour = df_clean.groupBy("hour").agg(avg("traffic_volume").alias("avg_volume"))
traffic_by_hour.show(24)

# Guardar resultados en una carpeta de salida
output_path = "/home/vboxuser/bigdata_proyecto/salida_batch"
traffic_by_hour.coalesce(1).write.mode("overwrite").csv(output_path, header=True)

print(f"✅ Resultados guardados en: {output_path}")

spark.stop()
