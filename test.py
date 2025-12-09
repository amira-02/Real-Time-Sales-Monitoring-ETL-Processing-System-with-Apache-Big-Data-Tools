import pandas as pd
import boto3
from io import StringIO, BytesIO
import os

def debug_tsv_file():
    print("=== Debugging TSV File Structure ===")
    
    # MinIO configuration
    minio_endpoint = "http://localhost:9000"
    access_key = "minioadmin"
    secret_key = "minioadmin"
    bucket_name = "output-data"
    tsv_key = "Plant_Produits_clean/part-r-00000"
    
    try:
        # Create MinIO client
        s3_client = boto3.client(
            's3',
            endpoint_url=minio_endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            verify=False
        )
        
        print(f"📥 Reading TSV from MinIO: {tsv_key}")
        
        # Read TSV file from MinIO
        response = s3_client.get_object(Bucket=bucket_name, Key=tsv_key)
        tsv_content = response['Body'].read().decode('utf-8')
        
        # Split into lines and examine
        lines = tsv_content.split('\n')
        
        print(f"📊 File Analysis:")
        print(f"   Total lines: {len(lines)}")
        
        # Show first few lines
        print("\n🔍 First 10 lines:")
        for i, line in enumerate(lines[:10]):
            fields = line.split('\t')
            print(f"   Line {i+1}: {len(fields)} fields - {line[:100]}...")
        
        # Check the problematic line 44
        print(f"\n⚠️  Problematic line 44:")
        if len(lines) >= 44:
            line_44 = lines[43]  # 0-based index
            fields_44 = line_44.split('\t')
            print(f"   Line 44 has {len(fields_44)} fields")
            print(f"   Content: {line_44}")
            print(f"   Fields:")
            for j, field in enumerate(fields_44):
                print(f"     {j+1}: '{field}'")
        
        # Count fields per line
        print(f"\n📈 Field count distribution:")
        field_counts = {}
        for i, line in enumerate(lines):
            if line.strip():  # skip empty lines
                field_count = len(line.split('\t'))
                field_counts[field_count] = field_counts.get(field_count, 0) + 1
        
        for count, freq in sorted(field_counts.items()):
            print(f"   {count} fields: {freq} lines")
            
    except Exception as e:
        print(f"❌ Error: {str(e)}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    debug_tsv_file()