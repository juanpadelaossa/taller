# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession

# =====================================
# 1. Crear sesión Spark
# =====================================

spark = SparkSession.builder \
    .appName("Gold_to_CSV") \
    .getOrCreate()


# =====================================
# 2. Leer las 4 tablas desde GOLD
# =====================================

casos_modalidad = spark.read.parquet(
    "hdfs://namenode:9000/taller/gold/casos_modalidad"
)

edad_promedio_sexo = spark.read.parquet(
    "hdfs://namenode:9000/taller/gold/edad_promedio_sexo"
)

casos_barrio = spark.read.parquet(
    "hdfs://namenode:9000/taller/gold/casos_barrio"
)

extorsion_anio = spark.read.parquet(
    "hdfs://namenode:9000/taller/gold/extorsion_anio"
)


# =====================================
# 3. Mostrar datos por consola
# =====================================

print("Casos por modalidad")
casos_modalidad.show()

print("Edad promedio por sexo")
edad_promedio_sexo.show()

print("Casos por barrio")
casos_barrio.show()

print("Dataset con año")
extorsion_anio.show(5)


# =====================================
# 4. Guardar en CSV
# =====================================

casos_modalidad.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("hdfs://namenode:9000/taller/csv/casos_modalidad")

edad_promedio_sexo.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("hdfs://namenode:9000/taller/csv/edad_promedio_sexo")

casos_barrio.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("hdfs://namenode:9000/taller/csv/casos_barrio")

extorsion_anio.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("hdfs://namenode:9000/taller/csv/extorsion_anio")


print("Archivos CSV exportados correctamente")