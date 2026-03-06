import boto3

# Your unique bucket names — siddh makes them unique globally
BUCKETS = [
    'supplyflow-bronze-siddh',   # Raw incoming data
    'supplyflow-silver-siddh',   # Cleaned Parquet data
    'supplyflow-gold-siddh',     # Aggregated KPI tables
    'supplyflow-speed-siddh',    # Real-time Kinesis events
    'supplyflow-athena-siddh',   # Athena query results
]

REGION = 'ap-south-1'

def create_buckets():
    s3 = boto3.client('s3', region_name=REGION)
    
    for bucket in BUCKETS:
        try:
            s3.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={
                    'LocationConstraint': REGION
                }
            )
            print(f"✅ Created: {bucket}")
        except Exception as e:
            print(f"❌ Error creating {bucket}: {e}")

def verify_buckets():
    s3 = boto3.client('s3', region_name=REGION)
    response = s3.list_buckets()
    print("\n📦 Your S3 Buckets:")
    for bucket in response['Buckets']:
        if 'supplyflow' in bucket['Name']:
            print(f"  ✅ {bucket['Name']}")

if __name__ == "__main__":
    print("🚀 Creating S3 buckets in ap-south-1...\n")
    create_buckets()
    verify_buckets()
    print("\n🎉 All buckets ready!")