# ============================================================
# chicago_api_ingest.py
# Fetches Chicago Taxi trip data from Socrata REST API
# Uploads to S3 Bronze bucket as Parquet
# ============================================================

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
import io
from datetime import datetime, timezone, timedelta
from config import (
    AWS_REGION, S3_BRONZE_BUCKET,
    BRONZE_CHICAGO_PREFIX,
    CHICAGO_API_URL,
    CHICAGO_API_LIMIT,
    CHICAGO_API_DAYS_BACK
)

def fetch_trips(date_from, limit=5000, offset=0):
    """Fetch one page of trips from Chicago Socrata API"""
    params = {
        '$where':  f"trip_start_timestamp >= '{date_from}'",
        '$limit':  limit,
        '$offset': offset,
        '$order':  'trip_start_timestamp ASC'
    }
    response = requests.get(CHICAGO_API_URL, params=params, timeout=30)
    response.raise_for_status()
    return response.json()

def clean_trips(records):
    """Convert raw API records to clean DataFrame"""
    df = pd.DataFrame(records)
    
    if df.empty:
        return df
    
    # Keep only useful columns
    keep_cols = [
        'trip_id', 'trip_start_timestamp', 'trip_end_timestamp',
        'trip_seconds', 'trip_miles', 'pickup_community_area',
        'dropoff_community_area', 'fare', 'tip', 'tolls',
        'extras', 'trip_total', 'payment_type', 'company'
    ]
    
    # Only keep columns that exist in the response
    existing_cols = [c for c in keep_cols if c in df.columns]
    df = df[existing_cols]
    
    # Convert all object columns to string
    for col in df.select_dtypes(include=['object']).columns:
        df[col] = df[col].astype(str)
    
    # Convert numeric columns
    for col in ['trip_seconds', 'trip_miles', 'fare',
                'tip', 'tolls', 'extras', 'trip_total']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')
    
    # Convert timestamp columns
    for col in ['trip_start_timestamp', 'trip_end_timestamp']:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors='coerce')
    
    # Add ingestion metadata
    df['ingested_at'] = datetime.now(timezone.utc).isoformat()
    
    return df

def upload_to_s3(df, batch_num, date_str):
    """Upload a batch DataFrame to S3 Bronze as Parquet"""
    s3     = boto3.client('s3', region_name=AWS_REGION)
    s3_key = f"{BRONZE_CHICAGO_PREFIX}/{date_str}/batch_{batch_num:04d}.parquet"
    
    table = pa.Table.from_pandas(df, preserve_index=False)
    buf   = io.BytesIO()
    pq.write_table(table, buf, compression='snappy')
    buf.seek(0)
    
    s3.put_object(
        Bucket      = S3_BRONZE_BUCKET,
        Key         = s3_key,
        Body        = buf.getvalue(),
        ContentType = 'application/octet-stream',
        Metadata    = {
            'source'     : 'chicago-tlc-api',
            'layer'      : 'bronze',
            'batch'      : str(batch_num),
            'row_count'  : str(len(df))
        }
    )
    return s3_key

def ingest_chicago_trips(days_back=7, max_records=50000):
    """
    Main ingestion function
    days_back   : how many days of data to fetch
    max_records : cap total records (keep within free tier)
    """
    print("=" * 55)
    print("  SupplyFlow Pro — Chicago API Ingestion")
    print("=" * 55)
    
    date_from  = (datetime.now() - timedelta(days=days_back)
                  ).strftime('%Y-%m-%dT00:00:00')
    date_str   = datetime.now().strftime('%Y/%m/%d')
    
    print(f"\n📡 Fetching Chicago trips from: {date_from}")
    print(f"   Max records cap : {max_records:,}")
    print(f"   Batch size      : {CHICAGO_API_LIMIT:,}\n")
    
    offset      = 0
    batch_num   = 1
    total_rows  = 0
    s3_keys     = []
    
    while total_rows < max_records:
        print(f"  📥 Fetching batch {batch_num} "
              f"(offset {offset:,})...")
        
        try:
            records = fetch_trips(
                date_from,
                limit  = CHICAGO_API_LIMIT,
                offset = offset
            )
        except Exception as e:
            print(f"  ❌ API error: {e}")
            break
        
        if not records:
            print("  ℹ️  No more records from API.")
            break
        
        # Clean
        df = clean_trips(records)
        
        if df.empty:
            break
        
        # Upload batch to S3
        s3_key = upload_to_s3(df, batch_num, date_str)
        s3_keys.append(s3_key)
        
        total_rows += len(df)
        print(f"  ✅ Batch {batch_num}: {len(df):,} rows "
              f"→ s3://{S3_BRONZE_BUCKET}/{s3_key}")
        
        # Stop if we got fewer records than limit
        if len(records) < CHICAGO_API_LIMIT:
            print("  ℹ️  Last batch received — all data fetched.")
            break
        
        offset    += CHICAGO_API_LIMIT
        batch_num += 1
    
    return total_rows, s3_keys

def verify_uploads(s3_keys):
    """Verify all uploaded files exist in S3"""
    print("\n🔍 Verifying uploads in S3...")
    s3          = boto3.client('s3', region_name=AWS_REGION)
    total_size  = 0
    
    for key in s3_keys:
        response    = s3.head_object(Bucket=S3_BRONZE_BUCKET, Key=key)
        size_kb     = response['ContentLength'] / 1024
        total_size += response['ContentLength']
        print(f"  ✅ {key.split('/')[-1]} — {size_kb:.1f} KB")
    
    print(f"\n  📦 Total uploaded: "
          f"{total_size/1024/1024:.2f} MB "
          f"across {len(s3_keys)} file(s)")

if __name__ == "__main__":
    
    # Fetch last 7 days, max 50,000 records (free tier safe)
    total, keys = ingest_chicago_trips(
        days_back   = 365,  # Fetch up to 1 year back (API allows this)
        max_records = 50000
    )
    
    if keys:
        verify_uploads(keys)
        print(f"\n🎉 Chicago ingestion complete!")
        print(f"   Total rows ingested : {total:,}")
        print(f"   Files in S3 Bronze  : {len(keys)}")
    else:
        print("\n⚠️  No data fetched — check API or date range.")