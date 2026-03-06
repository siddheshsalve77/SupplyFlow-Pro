# ============================================================
# bronze_to_silver.py
# Pandas-based ETL — Bronze to Silver Layer
# Reads raw Parquet from S3 Bronze using pandas + boto3
# Cleans, casts, enriches and writes to S3 Silver
# ============================================================

import os
import sys
import boto3
import io
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime

# Add ingestion folder to path for config import
sys.path.append(os.path.join(os.path.dirname(__file__),
                             '..', '01_ingestion'))
from config import (
    AWS_REGION,
    S3_BRONZE_BUCKET, S3_SILVER_BUCKET, S3_SPEED_BUCKET,
    BRONZE_UCI_PREFIX, BRONZE_CHICAGO_PREFIX,
    BRONZE_SHIPMENT_PREFIX,
    SILVER_ORDERS_PREFIX, SILVER_TRIPS_PREFIX,
    SILVER_SHIPMENTS_PREFIX
)

# ── S3 Helper Functions ───────────────────────────────────────
def read_parquet_from_s3(bucket, prefix):
    """Read Parquet file from S3 using pandas"""
    s3 = boto3.client('s3', region_name=AWS_REGION)
    
    try:
        # List all parquet files in the prefix
        response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        
        if 'Contents' not in response:
            print(f"  ⚠️  No files found in {bucket}/{prefix}")
            return None
        
        dfs = []
        for obj in response.get('Contents', []):
            if obj['Key'].endswith('.parquet'):
                print(f"  📖 Reading s3://{bucket}/{obj['Key']}")
                obj_body = s3.get_object(Bucket=bucket, Key=obj['Key'])
                df = pd.read_parquet(io.BytesIO(obj_body['Body'].read()))
                dfs.append(df)
        
        if not dfs:
            print(f"  ⚠️  No .parquet files found")
            return None
        
        combined = pd.concat(dfs, ignore_index=True)
        print(f"  ✅ Total rows read: {len(combined):,}")
        return combined
        
    except Exception as e:
        print(f"  ❌ Error reading from S3: {e}")
        return None

def write_parquet_to_s3(df, bucket, prefix):
    """Write DataFrame to S3 as Parquet"""
    s3 = boto3.client('s3', region_name=AWS_REGION)
    date_str = datetime.now().strftime('%Y/%m/%d')
    s3_key = f"{prefix}/{date_str}/data.parquet"
    
    print(f"  💾 Writing to s3://{bucket}/{s3_key}")
    
    table = pa.Table.from_pandas(df, preserve_index=False)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression='snappy')
    buf.seek(0)
    
    s3.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=buf.getvalue(),
        ContentType='application/octet-stream'
    )
    
    print(f"  ✅ Written: {len(df):,} rows\n")
    return s3_key

# ── Quality Check ─────────────────────────────────────────────
def quality_check(df, name):
    """Run basic quality checks"""
    print(f"  🔍 Quality check: {name}")
    print(f"     Rows: {len(df):,}")
    print(f"     Columns: {len(df.columns)}")
    print(f"     Nulls: {df.isnull().sum().sum():,}")
    print()
    return len(df)

# ── Transform UCI Orders ──────────────────────────────────────
def transform_uci_orders():
    """Bronze → Silver for UCI retail orders"""
    print("📦 Transforming UCI Orders...")
    
    df = read_parquet_from_s3(S3_BRONZE_BUCKET, BRONZE_UCI_PREFIX)
    if df is None or len(df) == 0:
        print("  ❌ No data to transform\n")
        return 0
    
    quality_check(df, "UCI Orders (Bronze)")
    
    # Clean and transform
    df_clean = (df
        .drop_duplicates(subset=['invoice', 'stock_code'])
        .dropna(subset=['invoice', 'stock_code'])
    )
    
    df_clean['quantity'] = pd.to_numeric(df_clean['quantity'], errors='coerce')
    df_clean['price'] = pd.to_numeric(df_clean['price'], errors='coerce')
    df_clean = df_clean[(df_clean['quantity'] > 0) & (df_clean['price'] > 0)]
    
    df_clean['invoice'] = df_clean['invoice'].str.strip()
    df_clean['stock_code'] = df_clean['stock_code'].str.strip().str.upper()
    df_clean['description'] = df_clean['description'].str.strip()
    df_clean['country'] = df_clean['country'].str.strip().str.upper()
    
    df_clean['invoice_date'] = pd.to_datetime(df_clean['invoice_date'], errors='coerce')
    df_clean['total_amount'] = (df_clean['quantity'] * df_clean['price']).round(2)
    
    df_clean['order_year'] = df_clean['invoice_date'].dt.year
    df_clean['order_month'] = df_clean['invoice_date'].dt.month
    df_clean['order_day'] = df_clean['invoice_date'].dt.day
    
    df_clean['price_band'] = pd.cut(df_clean['price'],
        bins=[0, 5, 20, 100, float('inf')],
        labels=['LOW', 'MEDIUM', 'HIGH', 'PREMIUM'])
    
    df_clean['processed_at'] = datetime.now().isoformat()
    df_clean = df_clean.drop(columns=['source_sheet', 'ingested_at'], errors='ignore')
    
    quality_check(df_clean, "UCI Orders (Silver)")
    
    return write_parquet_to_s3(df_clean, S3_SILVER_BUCKET, SILVER_ORDERS_PREFIX)

# ── Transform Chicago Trips ───────────────────────────────────
def transform_chicago_trips():
    """Bronze → Silver for Chicago taxi trips"""
    print("🚕 Transforming Chicago Trips...")
    
    df = read_parquet_from_s3(S3_BRONZE_BUCKET, BRONZE_CHICAGO_PREFIX)
    if df is None or len(df) == 0:
        print("  ❌ No data to transform\n")
        return 0
    
    quality_check(df, "Chicago Trips (Bronze)")
    
    # Clean and transform
    df_clean = df.drop_duplicates(subset=['trip_id']).dropna(subset=['trip_id'])
    
    df_clean['trip_miles'] = pd.to_numeric(df_clean['trip_miles'], errors='coerce')
    df_clean['trip_total'] = pd.to_numeric(df_clean['trip_total'], errors='coerce')
    df_clean['fare'] = pd.to_numeric(df_clean['fare'], errors='coerce')
    df_clean['trip_seconds'] = pd.to_numeric(df_clean['trip_seconds'], errors='coerce').astype('Int64')
    
    df_clean['trip_start_timestamp'] = pd.to_datetime(df_clean['trip_start_timestamp'], errors='coerce')
    df_clean['trip_end_timestamp'] = pd.to_datetime(df_clean['trip_end_timestamp'], errors='coerce')
    
    df_clean['trip_year'] = df_clean['trip_start_timestamp'].dt.year
    df_clean['trip_month'] = df_clean['trip_start_timestamp'].dt.month
    
    df_clean['distance_band'] = pd.cut(df_clean['trip_miles'],
        bins=[0, 2, 10, float('inf')],
        labels=['SHORT', 'MEDIUM', 'LONG'])
    
    df_clean['processed_at'] = datetime.now().isoformat()
    df_clean = df_clean.drop(columns=['ingested_at'], errors='ignore')
    
    quality_check(df_clean, "Chicago Trips (Silver)")
    
    return write_parquet_to_s3(df_clean, S3_SILVER_BUCKET, SILVER_TRIPS_PREFIX)

# ── Transform Shipment Events ─────────────────────────────────
def transform_shipments():
    """Bronze → Silver for shipment events"""
    print("📬 Transforming Shipment Events...")
    
    df = read_parquet_from_s3(S3_SPEED_BUCKET, BRONZE_SHIPMENT_PREFIX)
    if df is None or len(df) == 0:
        print("  ❌ No data to transform\n")
        return 0
    
    quality_check(df, "Shipments (Speed)")
    
    # Clean and transform
    df_clean = df.drop_duplicates(subset=['event_id']).dropna(subset=['event_id'])
    
    df_clean['carrier'] = df_clean['carrier'].str.strip().str.upper()
    df_clean['status'] = df_clean['status'].str.strip().str.upper()
    df_clean['weather'] = df_clean['weather'].str.strip().str.upper()
    df_clean['pickup_zone'] = df_clean['pickup_zone'].str.strip().str.upper()
    df_clean['drop_zone'] = df_clean['drop_zone'].str.strip().str.upper()
    
    df_clean['event_timestamp'] = pd.to_datetime(df_clean['event_timestamp'], errors='coerce')
    df_clean['delay_hours'] = pd.to_numeric(df_clean['delay_hours'], errors='coerce')
    df_clean['temp_c'] = pd.to_numeric(df_clean['temp_c'], errors='coerce')
    df_clean['wind_kmh'] = pd.to_numeric(df_clean['wind_kmh'], errors='coerce')
    
    df_clean['is_delayed'] = df_clean['status'] == 'DELAYED'
    
    df_clean['event_year'] = df_clean['event_timestamp'].dt.year
    df_clean['event_month'] = df_clean['event_timestamp'].dt.month
    
    df_clean['processed_at'] = datetime.now().isoformat()
    
    quality_check(df_clean, "Shipments (Silver)")
    
    return write_parquet_to_s3(df_clean, S3_SILVER_BUCKET, SILVER_SHIPMENTS_PREFIX)

# ── Main ──────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 55)
    print("  SupplyFlow Pro — Bronze to Silver ETL")
    print("=" * 55 + "\n")

    start = datetime.now()
    results = {}

    # 1. UCI Orders
    try:
        results['uci_orders'] = transform_uci_orders()
    except Exception as e:
        print(f"❌ UCI Orders failed: {e}\n")
        results['uci_orders'] = 0

    # 2. Chicago Trips
    try:
        results['chicago_trips'] = transform_chicago_trips()
    except Exception as e:
        print(f"❌ Chicago Trips failed: {e}\n")
        results['chicago_trips'] = 0

    # 3. Shipment Events
    try:
        results['shipments'] = transform_shipments()
    except Exception as e:
        print(f"❌ Shipments failed: {e}\n")
        results['shipments'] = 0

    duration = (datetime.now() - start).seconds
    print("=" * 55)
    print("🎉 Bronze → Silver ETL Complete!")
    print(f"   UCI Orders    : {results['uci_orders']:,} rows" if isinstance(results['uci_orders'], int) else f"   UCI Orders    : {results['uci_orders']}")
    print(f"   Chicago Trips : {results['chicago_trips']:,} rows" if isinstance(results['chicago_trips'], int) else f"   Chicago Trips : {results['chicago_trips']}")
    print(f"   Shipments     : {results['shipments']:,} rows" if isinstance(results['shipments'], int) else f"   Shipments     : {results['shipments']}")
    print(f"   Duration      : {duration}s")
    print(f"   Silver bucket : s3://{S3_SILVER_BUCKET}/")
    print("=" * 55)