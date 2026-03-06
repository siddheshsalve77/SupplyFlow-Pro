# ============================================================
# config.py — Central configuration for SupplyFlow Pro
# All scripts import from this file — never hardcode values
# ============================================================

import os

# ── AWS Settings ────────────────────────────────────────────
AWS_REGION = 'ap-south-1'

# ── S3 Bucket Names ─────────────────────────────────────────
S3_BRONZE_BUCKET = 'supplyflow-bronze-siddh'
S3_SILVER_BUCKET = 'supplyflow-silver-siddh'
S3_GOLD_BUCKET   = 'supplyflow-gold-siddh'
S3_SPEED_BUCKET  = 'supplyflow-speed-siddh'
S3_ATHENA_BUCKET = 'supplyflow-athena-siddh'

# ── S3 Prefixes (folder structure inside buckets) ───────────
BRONZE_CHICAGO_PREFIX   = 'chicago/trips'
BRONZE_UCI_PREFIX       = 'uci/orders'
BRONZE_SHIPMENT_PREFIX  = 'shipments/events'

SILVER_TRIPS_PREFIX     = 'trips'
SILVER_ORDERS_PREFIX    = 'orders'
SILVER_SHIPMENTS_PREFIX = 'shipments'

GOLD_CARRIER_PREFIX     = 'carrier_performance'
GOLD_ZONE_PREFIX        = 'zone_demand'
GOLD_DELAY_PREFIX       = 'delay_root_cause'
GOLD_OTD_PREFIX         = 'monthly_otd'

# ── Kafka Settings ───────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
KAFKA_TOPIC_SHIPMENTS   = 'supplyflow-shipments'
KAFKA_TOPIC_TRIPS       = 'supplyflow-trips'
KAFKA_GROUP_ID          = 'supplyflow-consumer-group'

# ── Chicago Socrata API ──────────────────────────────────────
CHICAGO_API_URL         = 'https://data.cityofchicago.org/resource/ajtu-isnz.json'
CHICAGO_API_LIMIT       = 50000
CHICAGO_API_DAYS_BACK   = 30

# ── Open-Meteo Weather API ───────────────────────────────────
WEATHER_API_URL         = 'https://api.open-meteo.com/v1/forecast'
WEATHER_LAT             = 41.85    # Chicago coordinates
WEATHER_LON             = -87.65

# ── Shipment Event Settings ──────────────────────────────────
CARRIERS    = ['DHL', 'FedEx', 'UPS', 'BlueDart', 'Delhivery']
ZONES       = ['North', 'South', 'East', 'West', 'Central']
STATUSES    = ['PICKED_UP', 'IN_TRANSIT', 'OUT_FOR_DELIVERY',
               'DELIVERED', 'DELAYED']

# ── Local Data Paths ─────────────────────────────────────────
LOCAL_DATA_DIR      = 'data'
LOCAL_RAW_DIR       = 'data/raw'
LOCAL_UCI_DIR       = 'data/raw/uci'
LOCAL_CHICAGO_DIR   = 'data/raw/chicago'

# ── Glue Settings ────────────────────────────────────────────
GLUE_DATABASE_NAME      = 'supplyflow_db'
GLUE_CRAWLER_NAME       = 'supplyflow-crawler'
GLUE_IAM_ROLE           = 'AWSGlueServiceRole-supplyflow'

# ── Athena Settings ──────────────────────────────────────────
ATHENA_DATABASE         = 'supplyflow_db'
ATHENA_RESULTS_PREFIX   = 's3://supplyflow-athena-siddh/results/'

# ── Helper: print all config values ─────────────────────────
def print_config():
    print("=" * 50)
    print("  SupplyFlow Pro — Configuration")
    print("=" * 50)
    print(f"  Region         : {AWS_REGION}")
    print(f"  Bronze Bucket  : {S3_BRONZE_BUCKET}")
    print(f"  Silver Bucket  : {S3_SILVER_BUCKET}")
    print(f"  Gold Bucket    : {S3_GOLD_BUCKET}")
    print(f"  Speed Bucket   : {S3_SPEED_BUCKET}")
    print(f"  Kafka Broker   : {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"  Kafka Topic    : {KAFKA_TOPIC_SHIPMENTS}")
    print(f"  Glue Database  : {GLUE_DATABASE_NAME}")
    print("=" * 50)

if __name__ == "__main__":
    print_config()