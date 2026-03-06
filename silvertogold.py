# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# =====================================
# 1. Crear sesión de Spark
# =====================================

spark = SparkSession.builder \
    .appName("Silver_to_Gold_Extorsion") \
    .getOrCreate()


# =====================================
# 2. Leer datos desde SILVER
# =====================================

extorsion_silver = spark.read.parquet(
    "hdfs://namenode:9000/taller/silver/extorsion/"
)

print("Datos cargados desde SILVER")

extorsion_silver.show(5)
extorsion_silver.printSchema()


# =====================================
# TRANSFORMACIÓN 1
# Casos por modalidad (sin NULL)
# =====================================

casos_modalidad = extorsion_silver \
    .filter(col("modalidad").isNotNull()) \
    .groupBy("modalidad") \
    .count() \
    .orderBy(col("count").desc())

print("Casos por modalidad")
casos_modalidad.show()


# =====================================
# TRANSFORMACIÓN 2
# Promedio de edad por sexo (sin NULL)
# =====================================

edad_promedio_sexo = extorsion_silver \
    .filter(
        (col("sexo").isNotNull()) &
        (col("edad").isNotNull()) &
        (col("edad") > 0)
    ) \
    .groupBy("sexo") \
    .agg(
        avg("edad").alias("edad_promedio")
    )

print("Edad promedio por sexo")
edad_promedio_sexo.show()


# =====================================
# TRANSFORMACIÓN 3
# Casos por barrio (sin NULL)
# =====================================

casos_barrio = extorsion_silver \
    .filter(col("nombre_barrio").isNotNull()) \
    .groupBy("nombre_barrio") \
    .count() \
    .orderBy(col("count").desc())

print("Casos por barrio")
casos_barrio.show()


# =====================================
# TRANSFORMACIÓN 4
# Crear columna año del hecho
# =====================================

extorsion_anio = extorsion_silver \
    .filter(col("fecha_hecho").isNotNull()) \
    .withColumn(
        "anio_hecho",
        year(col("fecha_hecho"))
    )

print("Dataset con año del hecho")
extorsion_anio.select("fecha_hecho", "anio_hecho").show(5)


# =====================================
# 3. Guardar resultados en GOLD
# =====================================

casos_modalidad.coalesce(1).write \
    .mode("overwrite") \
    .parquet("hdfs://namenode:9000/taller/gold/casos_modalidad")


edad_promedio_sexo.coalesce(1).write \
    .mode("overwrite") \
    .parquet("hdfs://namenode:9000/taller/gold/edad_promedio_sexo")


casos_barrio.coalesce(1).write \
    .mode("overwrite") \
    .parquet("hdfs://namenode:9000/taller/gold/casos_barrio")


extorsion_anio.coalesce(1).write \
    .mode("overwrite") \
    .parquet("hdfs://namenode:9000/taller/gold/extorsion_anio")


print("Transformaciones guardadas correctamente en GOLD")