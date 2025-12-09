import pandas as pd
import boto3
from io import BytesIO

def accounts_tsv_to_parquet():
    print("=== Accounts_clean TSV to Parquet Conversion ===")
    
    # MinIO configuration
    minio_endpoint = "http://localhost:9000"
    access_key = "minioadmin"
    secret_key = "minioadmin"
    source_bucket = "output-data"  # Bucket source
    target_bucket = "parquet-data"  # Bucket destination
    tsv_key = "Accounts_clean/part-r-00000"
    parquet_key = "Accounts_clean.parquet"
    
    try:
        # Create MinIO client
        s3_client = boto3.client(
            's3',
            endpoint_url=minio_endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            verify=False
        )
        
        # Check or create bucket
        try:
            s3_client.head_bucket(Bucket=target_bucket)
            print(f"✅ Bucket '{target_bucket}' exists")
        except:
            print(f"📦 Creating bucket '{target_bucket}'...")
            s3_client.create_bucket(Bucket=target_bucket)
            print(f"✅ Bucket '{target_bucket}' created successfully")
        
        print(f"\n📥 Reading TSV from MinIO: s3a://{source_bucket}/{tsv_key}")
        response = s3_client.get_object(Bucket=source_bucket, Key=tsv_key)
        tsv_content = response['Body'].read().decode('utf-8')
        lines = tsv_content.strip().split('\n')
        
        # Correct headers for Accounts_clean (with street_name and Street_number)
        correct_headers = [
            'country_code',
            'Account',
            'Master_id',
            'Account_id',
            'latitude2',
            'longitude',
            'street_name',
            'Street_number',
            'Is_Master_Account',
            'Region',
            'Latitude_Rounded',
            'Longitude_Rounded'
        ]
        print(f"📋 Using correct headers: {correct_headers}")
        print(f"📊 Processing {len(lines)} lines...")
        
        # Process data
        data = []
        for i, line in enumerate(lines, 1):
            if line.strip():
                fields = line.split(',')
                if len(fields) == len(correct_headers):
                    data.append(fields)
                elif len(fields) > len(correct_headers):
                    data.append(fields[:len(correct_headers)])
                    print(f"⚠️  Line {i}: Truncated from {len(fields)} to {len(correct_headers)} fields")
                else:
                    padded_fields = fields + [''] * (len(correct_headers) - len(fields))
                    data.append(padded_fields)
                    print(f"⚠️  Line {i}: Padded from {len(fields)} to {len(correct_headers)} fields")
        
        # Create DataFrame
        df = pd.DataFrame(data, columns=correct_headers)
        print(f"✅ Successfully created DataFrame")
        
        # Data analysis
        print("\n📊 Data Analysis:")
        print(f"   Records: {len(df):,}")
        print(f"   Columns: {len(df.columns)}")
        print(f"   Column names: {list(df.columns)}")
        print("\n🔍 First 5 rows:")
        print(df.head(5))
        
        # Data types before cleaning
        print("\n📝 Data Types before cleaning:")
        for col in df.columns:
            print(f"   {col}: {df[col].dtype}")
        
        # Clean the data
        print("\n🧹 Cleaning data...")
        
        # Convert IDs to strings (since they're stored as chararray in Pig)
        id_columns = ['Master_id', 'Account_id']
        for col in id_columns:
            try:
                df[col] = df[col].astype(str).str.strip()
                print(f"   ✅ Cleaned {col} as string")
            except Exception as e:
                print(f"   ⚠️ Could not clean {col}: {e}")
        
        # Convert latitude/longitude to float
        coord_columns = ['latitude2', 'longitude', 'Latitude_Rounded', 'Longitude_Rounded']
        for col in coord_columns:
            try:
                df[col] = pd.to_numeric(df[col], errors='coerce')
                print(f"   ✅ Converted {col} to float")
            except Exception as e:
                print(f"   ⚠️ Could not convert {col} to float: {e}")
        
        # Convert Is_Master_Account to boolean
        try:
            df['Is_Master_Account'] = df['Is_Master_Account'].str.lower().map({'true': True, 'false': False})
            print(f"   ✅ Converted Is_Master_Account to boolean")
        except Exception as e:
            print(f"   ⚠️ Could not convert Is_Master_Account to boolean: {e}")
        
        # Clean string columns (remove quotes/whitespace)
        string_columns = ['country_code', 'Account', 'Region', 'street_name', 'Street_number']
        for col in string_columns:
            try:
                df[col] = df[col].str.strip().str.replace(r'^"|"$', '', regex=True)
                print(f"   ✅ Cleaned {col}")
            except Exception as e:
                print(f"   ⚠️ Could not clean {col}: {e}")
        
        print("\n📝 Data Types after cleaning:")
        for col in df.columns:
            print(f"   {col}: {df[col].dtype}")
        
        # Show statistics
        print("\n📈 Data Statistics:")
        print(f"   Total Accounts: {len(df)}")
        print(f"   Unique Accounts: {df['Account'].nunique()}")
        print(f"   Unique Countries: {df['country_code'].nunique()}")
        print(f"   Unique Regions: {df['Region'].nunique()}")
        print(f"   Master Accounts: {df['Is_Master_Account'].sum() if df['Is_Master_Account'].dtype == 'bool' else 'N/A'}")
        
        print("\n🌍 Region distribution:")
        print(df['Region'].value_counts())
        
        print("\n🏠 Sample street data:")
        street_sample = df[['Account', 'street_name', 'Street_number']].head(5)
        print(street_sample)
        
        # Convert to Parquet
        print(f"\n🔄 Converting to Parquet...")
        parquet_buffer = BytesIO()
        df.to_parquet(parquet_buffer, index=False, engine='pyarrow', compression='snappy')
        parquet_size = parquet_buffer.tell()
        parquet_buffer.seek(0)
        
        # Upload to MinIO
        print(f"📤 Uploading to MinIO: s3a://{target_bucket}/{parquet_key}")
        s3_client.put_object(
            Bucket=target_bucket,
            Key=parquet_key,
            Body=parquet_buffer.read(),
            ContentType='application/parquet'
        )
        
        print(f"✅ Successfully converted and uploaded to: {parquet_key}")
        print(f"📁 Records processed: {len(df):,}")
        print(f"💾 File size: {parquet_size:,} bytes ({parquet_size / 1024:.2f} KB)")
        
        # Verify upload
        print(f"\n🔍 Verifying upload...")
        response = s3_client.head_object(Bucket=target_bucket, Key=parquet_key)
        print(f"✅ Parquet file uploaded successfully, size: {response['ContentLength']:,} bytes")
        
        # Test readback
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
    accounts_tsv_to_parquet()