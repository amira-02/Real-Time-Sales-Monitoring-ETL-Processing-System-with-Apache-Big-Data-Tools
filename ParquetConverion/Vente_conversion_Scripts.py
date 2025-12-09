import pandas as pd
import boto3
import json
from io import BytesIO

def sales_tsv_to_parquet_json():
    # Config MinIO
    minio_endpoint = "http://localhost:9000"
    access_key = "minioadmin"
    secret_key = "minioadmin"
    source_bucket = "output-data"
    target_bucket = "parquet-data"
    tsv_key = "Products_Vente_clean/part-r-00000"
    parquet_key = "Products_Vente.parquet"

    s3 = boto3.client(
        's3',
        endpoint_url=minio_endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        verify=False
    )

    # 1. Lecture du fichier TSV (JSON ligne par ligne)
    obj = s3.get_object(Bucket=source_bucket, Key=tsv_key)
    lines = obj['Body'].read().decode('utf-8').splitlines()

    data = []
    for line in lines:
        if line.strip():
            try:
                data.append(json.loads(line))
            except json.JSONDecodeError:
                continue

    df = pd.DataFrame(data)

    # 2. Nettoyage
    df['Account_id'] = df['Account_id'].astype(str)
    df['Product_id'] = df['Product_id'].astype(str)

    numeric_cols = ['Sales_USD','Price_USD','COGS_USD','Total_Amount','Discount','Net_Amount']
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce').fillna(0).astype('int32')

    # LA LIGNE IMPORTANTE : on garde seulement la DATE (sans heure)
    df['Date_Time'] = pd.to_datetime(df['Date_Time'], errors='coerce').dt.date

    # 3. Affichage des 9 premières lignes dans le terminal
    print("\n=== Aperçu des 9 premières lignes (Date_Time en type DATE) ===\n")
    # On remet les colonnes dans l’ordre que tu aimes
    cols_order = ['Product_id', 'Date_Time', 'quantity', 'Sales_USD', 'Price_USD',
                   'Account_id', 'Region', 'Sales_Channel', 'Total_Amount']
    print(df[cols_order].head(9).to_string(index=False))

    # 4. Écriture Parquet + upload
    buffer = BytesIO()
    df.to_parquet(buffer, index=False, engine='pyarrow', compression='snappy')
    buffer.seek(0)

    s3.put_object(
        Bucket=target_bucket,
        Key=parquet_key,
        Body=buffer.getvalue(),
        ContentType='application/octet-stream'
    )

    print(f"\nParquet uploadé → s3a://{target_bucket}/{parquet_key}")
    print(f"{len(df):,} lignes traitées – Date_Time est maintenant de vrai type DATE")

if __name__ == "__main__":
    sales_tsv_to_parquet_json()