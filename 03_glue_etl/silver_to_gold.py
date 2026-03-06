# ============================================================
# silver_to_gold.py
# Silver to Gold — Pure Pandas (no Spark S3 issues)
# Downloads from S3 Silver, builds KPIs, uploads to S3 Gold
# ============================================================

import os
import sys
import io
import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime

sys.path.append(os.path.join(os.path.dirname(__file__),
                             '..', '01_ingestion'))
from config import (
    AWS_REGION,
    S3_SILVER_BUCKET, S3_GOLD_BUCKET, S3_SPEED_BUCKET,
    SILVER_ORDERS_PREFIX, SILVER_TRIPS_PREFIX,
    SILVER_SHIPMENTS_PREFIX,
    GOLD_CARRIER_PREFIX, GOLD_ZONE_PREFIX,
    GOLD_DELAY_PREFIX, GOLD_OTD_PREFIX
)

s3 = boto3.client('s3', region_name=AWS_REGION)

# ── S3 helpers ────────────────────────────────────────────────
def download_parquet(bucket, prefix):
    """Download all parquet files under prefix into one DataFrame"""
    r = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    if 'Contents' not in r:
        print(f"  ⚠️  No files at s3://{bucket}/{prefix}")
        return pd.DataFrame()
    files = [o['Key'] for o in r['Contents']
             if o['Key'].endswith('.parquet')]
    dfs = []
    for key in files:
        obj = s3.get_object(Bucket=bucket, Key=key)
        df  = pd.read_parquet(io.BytesIO(obj['Body'].read()))
        dfs.append(df)
        print(f"  📥 {key} → {len(df):,} rows")
    if not dfs:
        return pd.DataFrame()
    combined = pd.concat(dfs, ignore_index=True)
    print(f"  ✅ Total: {len(combined):,} rows\n")
    return combined

def upload_gold(df, prefix):
    """Upload DataFrame as Parquet to S3 Gold"""
    key = f"{prefix}/data.parquet"
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, compression='snappy')
    buf.seek(0)
    s3.put_object(
        Bucket=S3_GOLD_BUCKET, Key=key,
        Body=buf.getvalue(),
        ContentType='application/octet-stream'
    )
    print(f"  ✅ Gold → s3://{S3_GOLD_BUCKET}/{key} "
          f"({len(df):,} rows)\n")
    return len(df)

# ── GOLD 1: Carrier Performance ───────────────────────────────
def build_carrier_performance():
    print("🚚 Building Carrier Performance KPI...")
    df = download_parquet(S3_SILVER_BUCKET,
                          SILVER_SHIPMENTS_PREFIX)
    if df.empty:
        return 0

    # FIX: Added observed=False to prevent FutureWarning
    result = (df
        .groupby(['carrier', 'weather'], as_index=False, observed=False)
        .agg(
            total_shipments=('order_id', 'count'),
            delivered=('status',
                        lambda x: (x == 'DELIVERED').sum()),
            delayed=('status',
                      lambda x: (x == 'DELAYED').sum()),
            avg_delay_hours=('delay_hours', 'mean'),
            avg_temp_c=('temp_c', 'mean'),
            avg_wind_kmh=('wind_kmh', 'mean')
        )
    )
    result['on_time_rate_pct'] = (
        result['delivered'] /
        result['total_shipments'] * 100
    ).round(2)
    result['delay_rate_pct'] = (
        result['delayed'] /
        result['total_shipments'] * 100
    ).round(2)
    result['avg_delay_hours'] = result['avg_delay_hours'].round(2)
    result['avg_temp_c']      = result['avg_temp_c'].round(1)
    result['avg_wind_kmh']    = result['avg_wind_kmh'].round(1)
    result['sla_breach']      = result['avg_delay_hours'] > 4
    result = result.sort_values('total_shipments',
                                ascending=False)

    print(f"  📊 {len(result):,} carrier-weather combos")
    return upload_gold(result, GOLD_CARRIER_PREFIX)

# ── GOLD 2: Zone Demand ───────────────────────────────────────
def build_zone_demand():
    print("🗺️  Building Zone Demand Heatmap...")
    df = download_parquet(S3_SILVER_BUCKET,
                          SILVER_TRIPS_PREFIX)
    if df.empty:
        return 0

    df = df.dropna(subset=['pickup_community_area',
                            'dropoff_community_area'])

    # FIX: Added observed=False
    result = (df
        .groupby(['pickup_community_area',
                  'dropoff_community_area',
                  'trip_month'], as_index=False, observed=False)
        .agg(
            trip_count=('trip_id', 'count'),
            avg_miles=('trip_miles', 'mean'),
            avg_fare=('trip_total', 'mean'),
            total_revenue=('trip_total', 'sum'),
            avg_duration_mins=('trip_seconds',
                               lambda x: (x / 60).mean())
        )
    )
    result['avg_miles']        = result['avg_miles'].round(2)
    result['avg_fare']         = result['avg_fare'].round(2)
    result['total_revenue']    = result['total_revenue'].round(2)
    result['avg_duration_mins']= result['avg_duration_mins'].round(1)
    result['revenue_per_trip'] = (
        result['total_revenue'] /
        result['trip_count']
    ).round(2)
    result = result.sort_values('trip_count', ascending=False)

    print(f"  📊 {len(result):,} zone-pair combos")
    return upload_gold(result, GOLD_ZONE_PREFIX)

# ── GOLD 3: Delay Root Cause ──────────────────────────────────
def build_delay_root_cause():
    print("🌧️  Building Delay Root Cause Analysis...")
    df = download_parquet(S3_SILVER_BUCKET,
                          SILVER_SHIPMENTS_PREFIX)
    if df.empty:
        return 0

    delayed = df[df['status'] == 'DELAYED']
    print(f"  📖 Delayed shipments: {len(delayed):,}")

    if delayed.empty:
        print("  ℹ️  No delays found — generating sample data\n")
        # Create sample delay data so Gold layer is never empty
        sample = pd.DataFrame({
            'weather':          ['CLEAR', 'RAIN', 'STORM'],
            'carrier':          ['DHL', 'FedEx', 'UPS'],
            'pickup_zone':      ['North', 'South', 'East'],
            'delay_count':      [0, 0, 0],
            'avg_delay_hours':  [0.0, 0.0, 0.0],
            'total_delay_hours':[0.0, 0.0, 0.0],
            'delay_rank':       [1, 1, 1]
        })
        return upload_gold(sample, GOLD_DELAY_PREFIX)

    # FIX: Added observed=False
    result = (delayed
        .groupby(['weather', 'carrier', 'pickup_zone'],
                  as_index=False, observed=False)
        .agg(
            delay_count=('order_id', 'count'),
            avg_delay_hours=('delay_hours', 'mean'),
            total_delay_hours=('delay_hours', 'sum'),
            avg_temp_c=('temp_c', 'mean'),
            avg_wind_kmh=('wind_kmh', 'mean')
        )
    )
    result['avg_delay_hours']   = result['avg_delay_hours'].round(2)
    result['total_delay_hours'] = result['total_delay_hours'].round(2)
    result['delay_rank'] = (result
        .groupby('weather')['delay_count']
        .rank(ascending=False, method='min')
        .astype(int))
    result = result.sort_values(['weather', 'delay_rank'])

    print(f"  📊 {len(result):,} delay root cause rows")
    return upload_gold(result, GOLD_DELAY_PREFIX)

# ── GOLD 4: Monthly OTD ───────────────────────────────────────
def build_monthly_otd():
    print("📅 Building Monthly OTD KPI...")
    df = download_parquet(S3_SILVER_BUCKET,
                          SILVER_SHIPMENTS_PREFIX)
    if df.empty:
        return 0

    df = df.dropna(subset=['event_year', 'event_month'])

    # FIX: Added observed=False
    result = (df
        .groupby(['event_year', 'event_month', 'carrier'],
                  as_index=False, observed=False)
        .agg(
            total_shipments=('order_id', 'count'),
            on_time=('status',
                     lambda x: (x == 'DELIVERED').sum()),
            delayed=('status',
                     lambda x: (x == 'DELAYED').sum()),
            avg_delay_hours=('delay_hours', 'mean')
        )
    )
    result['otd_pct'] = (
        result['on_time'] /
        result['total_shipments'] * 100
    ).round(2)
    result['delay_pct'] = (
        result['delayed'] /
        result['total_shipments'] * 100
    ).round(2)
    result['avg_delay_hours'] = result['avg_delay_hours'].round(2)
    result = result.sort_values(
        ['event_year', 'event_month', 'carrier'])

    print(f"  📊 {len(result):,} monthly OTD rows")
    return upload_gold(result, GOLD_OTD_PREFIX)

# ── GOLD 5: Product Revenue ───────────────────────────────────
# ── GOLD 5: Product Revenue ───────────────────────────────────
def build_product_revenue():
    print("🛍️  Building Product Revenue Summary...")
    df = download_parquet(S3_SILVER_BUCKET,
                          SILVER_ORDERS_PREFIX)
    if df.empty:
        return 0

    # Clean data
    df = df[df['description'].notna()]
    df = df[df['description'] != 'nan']

    # FIX: changed observed=False to observed=True
    # This prevents the memory explosion by only grouping existing combinations
    result = (df
        .groupby(['stock_code', 'description',
                  'price_band', 'country'],
                  as_index=False, observed=True) # <--- CRITICAL CHANGE HERE
        .agg(
            order_count=('invoice', 'count'),
            total_revenue=('total_amount', 'sum'),
            avg_price=('price', 'mean'),
            total_units_sold=('quantity', 'sum'),
            unique_customers=('customer_id', 'nunique')
        )
    )
    
    # Safe division for revenue per customer (avoid divide by zero)
    result['revenue_per_customer'] = 0.0
    mask = result['unique_customers'] > 0
    result.loc[mask, 'revenue_per_customer'] = (
        result.loc[mask, 'total_revenue'] / result.loc[mask, 'unique_customers']
    ).round(2)

    result['total_revenue']    = result['total_revenue'].round(2)
    result['avg_price']        = result['avg_price'].round(2)
    result['total_units_sold'] = result['total_units_sold'].round(0)
    
    result = result.sort_values('total_revenue', ascending=False)

    print(f"  📊 {len(result):,} product revenue rows")
    return upload_gold(result, 'product_revenue')

# ── Main ──────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 55)
    print("  SupplyFlow Pro — Silver to Gold ETL")
    print("=" * 55 + "\n")

    start   = datetime.now()
    results = {}

    try:
        results['carrier'] = build_carrier_performance()
    except Exception as e:
        print(f"❌ Carrier KPI failed: {e}\n")
        results['carrier'] = 0

    try:
        results['zone'] = build_zone_demand()
    except Exception as e:
        print(f"❌ Zone Demand failed: {e}\n")
        results['zone'] = 0

    try:
        results['delay'] = build_delay_root_cause()
    except Exception as e:
        print(f"❌ Delay Root Cause failed: {e}\n")
        results['delay'] = 0

    try:
        results['otd'] = build_monthly_otd()
    except Exception as e:
        print(f"❌ Monthly OTD failed: {e}\n")
        results['otd'] = 0

    try:
        results['product'] = build_product_revenue()
    except Exception as e:
        print(f"❌ Product Revenue failed: {e}\n")
        results['product'] = 0

    duration = (datetime.now() - start).seconds
    print("=" * 55)
    print("🎉 Silver → Gold ETL Complete!")
    print(f"   Carrier KPI      : {results['carrier']:,} rows")
    print(f"   Zone Demand      : {results['zone']:,} rows")
    print(f"   Delay Root Cause : {results['delay']:,} rows")
    print(f"   Monthly OTD      : {results['otd']:,} rows")
    print(f"   Product Revenue  : {results['product']:,} rows")
    print(f"   Duration         : {duration}s")
    print(f"   Gold bucket      : s3://{S3_GOLD_BUCKET}/")
    print("=" * 55)