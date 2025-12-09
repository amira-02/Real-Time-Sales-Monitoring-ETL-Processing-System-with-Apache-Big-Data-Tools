# -*- coding: utf-8 -*-
import time
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as _sum

spark = SparkSession.builder \
    .appName("SalesStream") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://172.17.0.3:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

print("=== DEMARRAGE DU STREAMING LIGNE PAR LIGNE ===")

# IMPORTANT: Supprimer l'ancien fichier CSV pour recommencer à zéro
if os.path.exists("/tmp/sales_stream.csv"):
    os.remove("/tmp/sales_stream.csv")
    print("Ancien fichier CSV supprime - Recommence a zero")

df = spark.read.parquet("s3a://parquet-data/Products_Vente")
sales = df.groupBy("Date_Time") \
          .agg(_sum("Sales_USD").alias("total_sales")) \
          .orderBy("Date_Time") \
          .toPandas()

print("Total de {} lignes a streamer".format(len(sales)))

for i in range(len(sales)):
    try:
        current_data = sales.iloc[:i+1]
        current_data.to_csv("/tmp/sales_stream.csv", index=False)
        print("[OK] Ligne {}/{} ajoutee - {}".format(
            i+1, len(sales), time.strftime('%H:%M:%S')))
        time.sleep(1)
    except Exception as e:
        print("[ERREUR]", e)

print("=== STREAMING TERMINE ===")
while True:
    sales.to_csv("/tmp/sales_stream.csv", index=False)
    print("[REFRESH] Donnees rafraichies a:", time.strftime('%H:%M:%S'))
    time.sleep(10)