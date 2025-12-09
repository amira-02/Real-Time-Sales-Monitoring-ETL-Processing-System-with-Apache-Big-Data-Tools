import pandas as pd
import boto3
from io import StringIO, BytesIO
import csv

def plant_produits_tsv_to_parquet():
    print("=== Plant_Produits_clean TSV to Parquet Conversion ===")
    
    # MinIO configuration
    minio_endpoint = "http://localhost:9000"
    access_key = "minioadmin"
    secret_key = "minioadmin"
    source_bucket = "output-data"  # Bucket source
    target_bucket = "parquet-data"  # Bucket destination
    tsv_key = "Plant_Produits_clean/part-r-00000"
    parquet_key = "Plant_Produits_clean.parquet"
    
    try:
        # Create MinIO client
        s3_client = boto3.client(
            's3',
            endpoint_url=minio_endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            verify=False
        )
        
        # Vérifier si le bucket parquet-data existe, sinon le créer
        print(f"🔍 Checking if bucket '{target_bucket}' exists...")
        try:
            s3_client.head_bucket(Bucket=target_bucket)
            print(f"✅ Bucket '{target_bucket}' exists")
        except:
            print(f"📦 Creating bucket '{target_bucket}'...")
            s3_client.create_bucket(Bucket=target_bucket)
            print(f"✅ Bucket '{target_bucket}' created successfully")
        
        print(f"\n📥 Reading TSV from MinIO: s3a://{source_bucket}/{tsv_key}")
        
        # Read TSV file from MinIO (source bucket)
        response = s3_client.get_object(Bucket=source_bucket, Key=tsv_key)
        tsv_content = response['Body'].read().decode('utf-8')
        
        # Split into lines
        lines = tsv_content.strip().split('\n')
        
        # Define the correct column names for Plant_Produits_clean
        correct_headers = [
            'Product_Family',
            'Product_Family_Id',
            'Product_Group',
            'Product_Group_id',
            'Product_Name',
            'Product_Name_id',
            'Product_Size',
            'Product_Type',
            'Category_Size',
            'Family_Group',
            'Is_Indoor',
            'Is_Outdoor'
        ]
        
        print(f"📋 Using correct headers: {correct_headers}")
        print(f"📊 Processing {len(lines)} lines...")
        
        # Process data
        data = []
        for i, line in enumerate(lines, 1):
            if line.strip():
                # Split by comma (not tab) since Pig uses PigStorage(',')
                fields = line.split(',')
                
                # Ensure we have exactly 12 fields
                if len(fields) == 12:
                    data.append(fields)
                elif len(fields) > 12:
                    # Take first 12 fields if there are more
                    data.append(fields[:12])
                    print(f"⚠️  Line {i}: Truncated from {len(fields)} to 12 fields")
                else:
                    # Pad with empty strings if fewer
                    padded_fields = fields + [''] * (12 - len(fields))
                    data.append(padded_fields)
                    print(f"⚠️  Line {i}: Padded from {len(fields)} to 12 fields")
        
        # Create DataFrame with correct headers
        df = pd.DataFrame(data, columns=correct_headers)
        
        print(f"✅ Successfully created DataFrame")
        
        # Data analysis
        print("\n📊 Data Analysis:")
        print(f"   Records: {len(df):,}")
        print(f"   Columns: {len(df.columns)}")
        print(f"   Column names: {list(df.columns)}")
        
        print("\n🔍 First 5 rows:")
        print(df.head(5))
        
        print("\n📝 Data Types before cleaning:")
        for col in df.columns:
            print(f"   {col}: {df[col].dtype}")
        
        # Clean the data
        print("\n🧹 Cleaning data...")
        
        # Convert ID columns to integers
        id_columns = ['Product_Family_Id', 'Product_Group_id', 'Product_Name_id']
        for col in id_columns:
            try:
                df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0).astype(int)
                print(f"   ✅ Converted {col} to integer")
            except Exception as e:
                print(f"   ⚠️  Could not convert {col} to integer: {e}")
        
        # Convert boolean columns (Is_Indoor, Is_Outdoor)
        boolean_columns = ['Is_Indoor', 'Is_Outdoor']
        for col in boolean_columns:
            try:
                # Convert 'true'/'false' strings to boolean
                df[col] = df[col].str.lower().map({'true': True, 'false': False})
                print(f"   ✅ Converted {col} to boolean")
            except Exception as e:
                print(f"   ⚠️  Could not convert {col} to boolean: {e}")
        
        # Clean string columns (remove extra quotes/whitespace)
        string_columns = ['Product_Family', 'Product_Group', 'Product_Name', 
                         'Product_Size', 'Product_Type', 'Category_Size', 'Family_Group']
        for col in string_columns:
            try:
                df[col] = df[col].str.strip().str.replace(r'^"|"$', '', regex=True)
                print(f"   ✅ Cleaned {col}")
            except Exception as e:
                print(f"   ⚠️  Could not clean {col}: {e}")
        
        print("\n📝 Data Types after cleaning:")
        for col in df.columns:
            print(f"   {col}: {df[col].dtype}")
        
        # Show some statistics
        print("\n📈 Data Statistics:")
        print(f"   Total Products: {len(df)}")
        print(f"   Unique Product Families: {df['Product_Family'].nunique()}")
        print(f"   Unique Product Groups: {df['Product_Group'].nunique()}")
        print(f"   Unique Product Names: {df['Product_Name'].nunique()}")
        print(f"   Indoor Products: {df['Is_Indoor'].sum() if df['Is_Indoor'].dtype == 'bool' else 'N/A'}")
        print(f"   Outdoor Products: {df['Is_Outdoor'].sum() if df['Is_Outdoor'].dtype == 'bool' else 'N/A'}")
        
        print("\n🔍 Sample Product Types:")
        print(df['Product_Type'].value_counts())
        
        # Convert to Parquet
        print(f"\n🔄 Converting to Parquet...")
        parquet_buffer = BytesIO()
        df.to_parquet(parquet_buffer, index=False, engine='pyarrow', compression='snappy')
        parquet_size = parquet_buffer.tell()
        parquet_buffer.seek(0)
        
        # Upload to MinIO in parquet-data bucket
        print(f"📤 Uploading to MinIO: s3a://{target_bucket}/{parquet_key}")
        s3_client.put_object(
            Bucket=target_bucket,  # Bucket destination séparé
            Key=parquet_key,
            Body=parquet_buffer.read(),
            ContentType='application/parquet'
        )
        
        print(f"✅ Successfully converted and uploaded to: {parquet_key}")
        print(f"📁 Records processed: {len(df):,}")
        print(f"💾 File size: {parquet_size:,} bytes ({parquet_size / 1024:.2f} KB)")
        
        # Verify the upload
        print(f"\n🔍 Verifying upload...")
        response = s3_client.head_object(Bucket=target_bucket, Key=parquet_key)
        print(f"✅ Parquet file uploaded successfully")
        print(f"📦 File size in MinIO: {response['ContentLength']:,} bytes")
        
        # Test reading back
        print(f"\n🧪 Testing readback from MinIO...")
        test_response = s3_client.get_object(Bucket=target_bucket, Key=parquet_key)
        test_parquet = test_response['Body'].read()
        test_df = pd.read_parquet(BytesIO(test_parquet))
        print(f"✅ Successfully read back: {len(test_df):,} records")
        print(f"\n🔍 Sample from Parquet file:")
        print(test_df.head(3))
        
        print("\n" + "="*60)
        print("✅ Conversion completed successfully!")
        print(f"📍 Source: s3a://{source_bucket}/{tsv_key}")
        print(f"📍 Destination: s3a://{target_bucket}/{parquet_key}")
        print("="*60)
        
    except Exception as e:
        print(f"❌ Error: {str(e)}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    plant_produits_tsv_to_parquet()
