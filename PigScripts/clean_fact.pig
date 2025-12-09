-- Load polluted JSON
fact_raw = LOAD '/data/Plant_FACT_polluted.json' USING JsonLoader(
    'Product_Family:chararray,
     Product_Family_Id:int,
     Product_Group:chararray,
     Product_Group_id:int,
     Product_Name:chararray,
     Product_Name_id:int,
     Product_Size:chararray,
     Produt_Type:chararray,
     Warehouse_ID:chararray,
     Currency:chararray,
     Is_Returned:chararray,
     Comment:chararray'
);

-- Remove added columns
fact_trimmed = FOREACH fact_raw GENERATE
    Product_Family, Product_Family_Id,
    Product_Group, Product_Group_id,
    Product_Name, Product_Name_id,
    Product_Size, Produt_Type;

-- Remove fully null rows
fact_notnull = FILTER fact_trimmed BY
    Product_Family IS NOT NULL OR Product_Group IS NOT NULL
    OR Product_Name IS NOT NULL OR Product_Size IS NOT NULL;

-- Remove duplicates
fact_clean = DISTINCT fact_notnull;

-- SAVE clean output in HDFS
STORE fact_clean INTO '/user/root/output/Plant_FACT_clean' USING JsonStorage();




<?xml version="1.0"?>
<configuration>
    <!-- Endpoint MinIO -->
    <property>
        <name>fs.s3a.endpoint</name>
        <value>http://172.17.0.2:9000</value>
    </property>
    
    <!-- Credentials MinIO -->
    <property>
        <name>fs.s3a.access.key</name>
        <value>minioadmin</value>
    </property>
    <property>
        <name>fs.s3a.secret.key</name>
        <value>minioadmin</value>
    </property>

    <!-- Accès style S3 pour MinIO -->
    <property>
        <name>fs.s3a.path.style.access</name>
        <value>true</value>
    </property>
    <property>
        <name>fs.s3a.connection.ssl.enabled</name>
        <value>false</value>
    </property>

    <!-- Paramètres numériques (TOUT EN OCTETS) -->
    <property>
        <name>io.file.buffer.size</name>
        <value>104857600</value>
    </property>
    <property>
        <name>fs.s3a.connection.maximum</name>
        <value>100</value>
    </property>
    <property>
        <name>fs.s3a.threads.max</name>
        <value>64</value>
    </property>
    <property>
        <name>fs.s3a.multipart.size</name>
        <value>104857600</value>
    </property>
    <property>
        <name>fs.s3a.block.size</name>
        <value>134217728</value>
    </property>
</configuration>






cat > /root/data_conversion/accounts_tsv_to_parquet.py << 'EOF'
# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession

# Create Spark session
spark = SparkSession.builder \
    .appName("Accounts CSV to Parquet Conversion") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://172.17.0.2:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# Input CSV file from Pig output
input_path = "s3a://output-data/Accounts_clean/part-r-00000"

print("Reading CSV file from: " + input_path)

# Read CSV file
df = spark.read.csv(
    input_path,
    header=False,
    inferSchema=True,
    sep=","
)

# Assign proper column names
df = df.toDF(
    "country_code", "Account", "Master_id", "Account_id",
    "latitude2", "longitude", "Is_Master_Account", "Region",
    "Latitude_Rounded", "Longitude_Rounded", "Total_Sales"
)

# Show schema
print("Schema:")
df.printSchema()

# Show sample data
print("Sample data:")
df.show(5, False)

# Output Parquet path
output_path = "s3a://bigdata/Accounts_clean_parquet/"

print("Writing Parquet file to: " + output_path)

# Write as Parquet
df.write.mode("overwrite").parquet(output_path)

print("Accounts CSV successfully converted to Parquet!")

spark.stop()
EOF




cat > /root/data_conversion/avro_tsv_to_parquet.py << 'EOF'
#!/usr/bin/env python
# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql.types import *
import sys

def convert_tsv_to_parquet():
    """
    Convertit un fichier TSV de MinIO en format Parquet
    Source: s3a://output-data/Accounts_clean/part-r-00000
    Destination: s3a://bigdata/Accounts_clean/
    """
    
    # Initialiser SparkSession avec configuration MinIO/S3
    spark = SparkSession.builder \
        .appName("TSV_to_Parquet_Converter") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()
    
    try:
        # Chemins source et destination
        source_path = "s3a://output-data/Accounts_clean/part-r-00000"
        destination_path = "s3a://bigdata/Accounts_clean/"
        
        print("Lecture du fichier TSV depuis: " + source_path)
        
        # Lire le fichier TSV
        # Option 1: Avec inférence automatique du schéma
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("sep", "\t") \
            .csv(source_path)
        
        # Option 2: Si vous connaissez le schéma, décommentez et adaptez:
        # schema = StructType([
        #     StructField("account_id", StringType(), True),
        #     StructField("account_name", StringType(), True),
        #     StructField("balance", DoubleType(), True),
        #     # Ajoutez vos colonnes ici
        # ])
        # df = spark.read \
        #     .option("header", "true") \
        #     .option("sep", "\t") \
        #     .schema(schema) \
        #     .csv(source_path)
        
        # Afficher les informations du DataFrame
        print("Nombre de lignes: " + str(df.count()))
        print("Schema du DataFrame:")
        df.printSchema()
        print("Apercu des donnees:")
        df.show(5, truncate=False)
        
        # Écrire en format Parquet
        print("Ecriture du fichier Parquet vers: " + destination_path)
        df.write \
            .mode("overwrite") \
            .parquet(destination_path)
        
        print("*** Conversion terminee avec succes! ***")
        
        # Vérifier le résultat
        print("\nVerification du fichier Parquet cree:")
        df_check = spark.read.parquet(destination_path)
        print("Nombre de lignes dans le Parquet: " + str(df_check.count()))
        
    except Exception as e:
        print("ERREUR lors de la conversion: " + str(e))
        import traceback
        traceback.print_exc()
        sys.exit(1)
    
    finally:
        spark.stop()

if __name__ == "__main__":
    convert_tsv_to_parquet()
EOF



spark-submit \
  --master local[*] \
  --packages org.apache.hadoop:hadoop-aws:3.3.1,com.amazonaws:aws-java-sdk-bundle:1.11.901 \
  /root/data_conversion/avro_tsv_to_parquet.py











  cat << 'EOF' > /tmp/tsv_to_parquet_cleaned.py
from pyspark.sql import SparkSession

# Create Spark session
spark = SparkSession.builder \
    .appName("TSV to Parquet Conversion (MinIO)") \
    .getOrCreate()

# MinIO configuration
spark._jsc.hadoopConfiguration().set("fs.s3a.access.key", "minioadmin")
spark._jsc.hadoopConfiguration().set("fs.s3a.secret.key", "minioadmin")
spark._jsc.hadoopConfiguration().set("fs.s3a.endpoint", "http://minio:9000")
spark._jsc.hadoopConfiguration().set("fs.s3a.path.style.access", "true")
spark._jsc.hadoopConfiguration().set("fs.s3a.connection.ssl.enabled", "false")  # HTTP

# ---------------------------
# 2017-cleaned
# ---------------------------
input_path_2017 = "s3a://processed-data/2017-cleaned/part-m-00000"

df_2017 = spark.read.csv(
    input_path_2017,
    header=False,      # your file has no header row
    inferSchema=True   # automatically detect column types
)

# Optional: give proper column names (example, adapt if needed)
df_2017 = df_2017.toDF(
    "Date", "Airline", "FlightNum", "Origin", "Dest",
    "DepTime", "ArrTime", "SchedDep", "SchedArr", "Distance",
    "Cancelled", "Status", "Route", "DelayCategory"
)

output_path_2017 = "s3a://processed-parquet/2017-cleaned/"
df_2017.write.mode("overwrite").parquet(output_path_2017)

# ---------------------------
# 2018-cleaned
# ---------------------------
input_path_2018 = "s3a://processed-data/2018-cleaned/part-m-00000"

df_2018 = spark.read.csv(
    input_path_2018,
    header=False,
    inferSchema=True
)

df_2018 = df_2018.toDF(
    "Date", "Airline", "FlightNum", "Origin", "Dest",
    "DepTime", "ArrTime", "SchedDep", "SchedArr", "Distance",
    "Cancelled", "Status", "Route", "DelayCategory"
)

output_path_2018 = "s3a://processed-parquet/2018-cleaned/"
df_2018.write.mode("overwrite").parquet(output_path_2018)

print("✅ TSV files 2017-cleaned and 2018-cleaned successfully converted to Parquet in MinIO bucket 'processed-parquet'.")
spark.stop()
EOF











 