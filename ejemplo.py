# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ========================================
# Inicializar SparkSession
# ========================================

spark = SparkSession.builder \
   .appName("Analisis Spark") \
   .getOrCreate()


# ========================================
# Leer archivo desde Bronze
# ========================================

extorsion_bronze = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .option("sep", ";") \
    .csv("hdfs://namenode:9000/taller/bronze/extorsion/extorsion.csv")

extorsion_bronze.show(4)
extorsion_bronze.printSchema()


# ========================================
# 1. Conteo antes de limpieza
# ========================================

filas_antes = extorsion_bronze.count()
print("Filas antes de limpieza:", filas_antes)


# ========================================
# 2. LIMPIEZA GENERAL
# ========================================

extorsion_clean = extorsion_bronze


# ----------------------------------------
# 2.1 Eliminar duplicados
# ----------------------------------------

extorsion_clean = extorsion_clean.dropDuplicates()


# ----------------------------------------
# 2.2 Normalizar espacios en columnas texto
# ----------------------------------------

for c in extorsion_clean.columns:
    extorsion_clean = extorsion_clean.withColumn(
        c,
        trim(col(c))
    )


# ----------------------------------------
# 2.3 Reemplazar valores que representan nulos
# ----------------------------------------

extorsion_clean = extorsion_clean.replace(
    ["SIN DATO", "Sin dato", "NA", "N/A", "NULL", ""],
    None
)


# ----------------------------------------
# 2.4 Eliminar solo filas completamente vacías
# ----------------------------------------

extorsion_clean = extorsion_clean.dropna(how="all")


# ========================================
# 3. Conteo después de limpieza
# ========================================

filas_despues = extorsion_clean.count()

print("Filas después de limpieza:", filas_despues)

filas_eliminadas = filas_antes - filas_despues

print("Filas eliminadas durante la limpieza:", filas_eliminadas)


# ========================================
# 4. Guardar en Silver (Parquet)
# ========================================

extorsion_clean.coalesce(1).write \
    .mode("overwrite") \
    .parquet("hdfs://namenode:9000/taller/silver/extorsion/")


print("Datos guardados correctamente en la zona Silver en formato Parquet")