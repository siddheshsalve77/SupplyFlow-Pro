import boto3

s3 = boto3.client('s3', region_name='ap-south-1')

buckets = [
    'supplyflow-bronze-siddh',
    'supplyflow-silver-siddh',
    'supplyflow-gold-siddh',
    'supplyflow-speed-siddh',
    'supplyflow-athena-siddh'
]

for bucket in buckets:
    print(f'\n📦 {bucket}')
    r = s3.list_objects_v2(Bucket=bucket)
    if 'Contents' in r:
        for obj in r['Contents']:
            size = obj['Size'] / 1024
            print(f'  ✅ {obj["Key"]} — {size:.1f} KB')
    else:
        print('  ⚠️  Empty')