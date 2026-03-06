# ============================================================
# uci_retail_ingest.py
# Reads UCI Online Retail II Excel file
# Converts to Parquet and uploads to S3 Bronze bucket
# ============================================================

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import os
import io
from datetime import datetime, timezone
from config import (
    AWS_REGION, S3_BRONZE_BUCKET,
    BRONZE_UCI_PREFIX, LOCAL_UCI_DIR
)

# ── Settings ─────────────────────────────────────────────────
EXCEL_FILE = os.path.join(LOCAL_UCI_DIR, 'online_retail_II.xlsx')
SHEETS     = ['Year 2009-2010', 'Year 2010-2011']

def read_excel_sheets():
    """Read both sheets from the Excel file and combine them"""
    print("📖 Reading UCI Excel file...")
    
    dfs = []
    for sheet in SHEETS:
        print(f"  Reading sheet: {sheet}...")
        df = pd.read_excel(EXCEL_FILE, sheet_name=sheet, engine='openpyxl')
        df['source_sheet'] = sheet
        dfs.append(df)
        print(f"  ✅ {sheet}: {len(df):,} rows")
    
    combined = pd.concat(dfs, ignore_index=True)
    print(f"\n📊 Total combined rows: {len(combined):,}")
    return combined

def clean_dataframe(df):
    """Basic cleaning before uploading to Bronze"""
    print("\n🧹 Cleaning data...")
    
    # Rename columns to snake_case
    df.columns = [
        'invoice', 'stock_code', 'description',
        'quantity', 'invoice_date', 'price',
        'customer_id', 'country', 'source_sheet'
    ]
    
    # Drop rows where invoice or stock_code is null
    before = len(df)
    df = df.dropna(subset=['invoice', 'stock_code'])
    print(f"  Dropped {before - len(df):,} rows with null invoice/stock_code")
    
    # Remove cancelled orders (invoices starting with C)
    before = len(df)
    df = df[~df['invoice'].astype(str).str.startswith('C')]
    print(f"  Removed {before - len(df):,} cancelled orders")
    
    # ── Fix all type conversions explicitly ──────────────────
    # Convert ALL object columns to string first
    for col in df.select_dtypes(include=['object']).columns:
        df[col] = df[col].astype(str)
    
    # Numeric columns
    df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce')
    df['price']    = pd.to_numeric(df['price'],    errors='coerce')
    
    # Datetime column
    df['invoice_date'] = pd.to_datetime(df['invoice_date'], errors='coerce')
    
    # Add ingestion timestamp (timezone aware)
    df['ingested_at'] = datetime.now(timezone.utc).isoformat()
    
    print(f"  ✅ Clean rows remaining: {len(df):,}")
    return df

def upload_to_s3_bronze(df):
    """Convert to Parquet and upload to S3 Bronze bucket"""
    print("\n☁️  Uploading to S3 Bronze bucket...")
    
    s3     = boto3.client('s3', region_name=AWS_REGION)
    date   = datetime.now().strftime('%Y/%m/%d')
    s3_key = f"{BRONZE_UCI_PREFIX}/{date}/online_retail.parquet"
    
    # Convert to Parquet in memory
    table = pa.Table.from_pandas(df, preserve_index=False)
    buf   = io.BytesIO()
    pq.write_table(table, buf, compression='snappy')
    buf.seek(0)
    
    # Upload to S3
    s3.put_object(
        Bucket      = S3_BRONZE_BUCKET,
        Key         = s3_key,
        Body        = buf.getvalue(),
        ContentType = 'application/octet-stream',
        Metadata    = {
            'source'         : 'uci-online-retail-ii',
            'ingestion_date' : date,
            'layer'          : 'bronze',
            'row_count'      : str(len(df))
        }
    )
    
    print(f"  ✅ Uploaded to s3://{S3_BRONZE_BUCKET}/{s3_key}")
    print(f"  📦 Rows uploaded: {len(df):,}")
    return s3_key

def verify_upload(s3_key):
    """Verify the file landed in S3"""
    print("\n🔍 Verifying upload...")
    s3       = boto3.client('s3', region_name=AWS_REGION)
    response = s3.head_object(Bucket=S3_BRONZE_BUCKET, Key=s3_key)
    size_mb  = response['ContentLength'] / 1024 / 1024
    print(f"  ✅ File found in S3!")
    print(f"  📁 Size    : {size_mb:.2f} MB")
    print(f"  🕐 Modified: {response['LastModified']}")

if __name__ == "__main__":
    print("=" * 55)
    print("  SupplyFlow Pro — UCI Retail Ingestion")
    print("=" * 55)
    
    # Step 1: Read Excel
    df = read_excel_sheets()
    
    # Step 2: Clean
    df = clean_dataframe(df)
    
    # Step 3: Upload to S3 Bronze
    s3_key = upload_to_s3_bronze(df)
    
    # Step 4: Verify
    verify_upload(s3_key)
    
    print("\n🎉 UCI ingestion complete!")
    print(f"   Data is now in s3://{S3_BRONZE_BUCKET}/{s3_key}")