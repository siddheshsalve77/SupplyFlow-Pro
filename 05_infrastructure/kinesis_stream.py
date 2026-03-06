import boto3

REGION      = 'ap-south-1'
STREAM_NAME = 'supplyflow-shipment-stream'

def create_kinesis_stream():
    kinesis = boto3.client('kinesis', region_name=REGION)
    
    try:
        kinesis.create_stream(
            StreamName=STREAM_NAME,
            ShardCount=1          # 1 shard = free tier
        )
        print(f"⏳ Creating stream '{STREAM_NAME}'...")
        
        # Wait until stream is active
        waiter = kinesis.get_waiter('stream_exists')
        waiter.wait(StreamName=STREAM_NAME)
        print(f"✅ Stream '{STREAM_NAME}' is now ACTIVE!")
        
    except kinesis.exceptions.ResourceInUseException:
        print(f"ℹ️  Stream '{STREAM_NAME}' already exists!")

def verify_stream():
    kinesis = boto3.client('kinesis', region_name=REGION)
    response = kinesis.describe_stream_summary(StreamName=STREAM_NAME)
    details  = response['StreamDescriptionSummary']
    
    print(f"\n📊 Stream Details:")
    print(f"  Name   : {details['StreamName']}")
    print(f"  Status : {details['StreamStatus']}")
    print(f"  Shards : {details['OpenShardCount']}")
    print(f"  Region : {REGION}")

if __name__ == "__main__":
    print("🚀 Creating Kinesis Data Stream...\n")
    create_kinesis_stream()
    verify_stream()
    print("\n🎉 Kinesis stream ready!")