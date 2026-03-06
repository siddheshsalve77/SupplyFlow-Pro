# ============================================================
# shipment_event_generator.py
# Generates realistic shipment lifecycle events
# Enriches with real weather from Open-Meteo API
# Saves events to S3 speed layer as Parquet
# ============================================================

import json
import time
import random
import uuid
import boto3
import io
import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Producer
from datetime import datetime, timezone
from config import (
    AWS_REGION, S3_SPEED_BUCKET,
    BRONZE_SHIPMENT_PREFIX,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_SHIPMENTS,
    CARRIERS, ZONES, STATUSES,
    WEATHER_API_URL,
    WEATHER_LAT, WEATHER_LON
)

# ── Weather fetch ─────────────────────────────────────────────
def get_weather():
    """Fetch real current weather from Open-Meteo (free, no key)"""
    try:
        params = {
            'latitude':  WEATHER_LAT,
            'longitude': WEATHER_LON,
            'current':   'temperature_2m,weathercode,windspeed_10m'
        }
        r    = requests.get(WEATHER_API_URL, params=params, timeout=5)
        curr = r.json()['current']
        code = curr['weathercode']

        if code >= 80:
            condition = 'STORM'
        elif code >= 70:
            condition = 'SNOW'
        elif code >= 60:
            condition = 'RAIN'
        else:
            condition = 'CLEAR'

        return {
            'temp_c':     curr['temperature_2m'],
            'wind_kmh':   curr['windspeed_10m'],
            'condition':  condition,
            'delay_risk': code >= 60
        }
    except Exception as e:
        print(f"  ⚠️  Weather API error: {e} — using CLEAR")
        return {
            'temp_c':     20.0,
            'wind_kmh':   10.0,
            'condition':  'CLEAR',
            'delay_risk': False
        }

# ── Event generator ───────────────────────────────────────────
def generate_event(weather):
    """Generate one shipment event enriched with weather"""

    # Higher chance of DELAYED when weather is bad
    if weather['delay_risk'] and random.random() < 0.4:
        status = 'DELAYED'
    else:
        status = random.choice(STATUSES[:-1])

    return {
        'event_id':        str(uuid.uuid4()),
        'order_id':        f"ORD-{random.randint(10000, 99999)}",
        'carrier':         random.choice(CARRIERS),
        'status':          status,
        'pickup_zone':     random.choice(ZONES),
        'drop_zone':       random.choice(ZONES),
        'weather':         weather['condition'],
        'temp_c':          weather['temp_c'],
        'wind_kmh':        weather['wind_kmh'],
        'delay_hours':     round(random.uniform(1, 24), 1)
                           if status == 'DELAYED' else 0.0,
        'event_timestamp': datetime.now(timezone.utc).isoformat()
    }

# ── Kafka producer ────────────────────────────────────────────
def create_producer():
    """Create Confluent Kafka producer pointing to bootstrap servers"""
    return Producer({
        'bootstrap.servers':       KAFKA_BOOTSTRAP_SERVERS,
        'socket.timeout.ms':       5000,
        'message.timeout.ms':      5000,
        'retries':                 2,
        'log_level':               3,   # Only ERROR level
    })

# ── Delivery callback ─────────────────────────────────────────
def delivery_report(err, msg):
    """Called once per message to confirm delivery"""
    if err is not None:
        pass  # Silently skip Kafka errors — S3 is our backup
    
# ── S3 backup writer ──────────────────────────────────────────
def save_batch_to_s3(events, batch_num):
    """Save each batch to S3 speed layer as Parquet"""
    s3       = boto3.client('s3', region_name=AWS_REGION)
    date_str = datetime.now(timezone.utc).strftime('%Y/%m/%d/%H')
    s3_key   = (f"{BRONZE_SHIPMENT_PREFIX}/"
                f"{date_str}/batch_{batch_num:04d}.parquet")

    df    = pd.DataFrame(events)
    table = pa.Table.from_pandas(df, preserve_index=False)
    buf   = io.BytesIO()
    pq.write_table(table, buf, compression='snappy')
    buf.seek(0)

    s3.put_object(
        Bucket      = S3_SPEED_BUCKET,
        Key         = s3_key,
        Body        = buf.getvalue(),
        ContentType = 'application/octet-stream',
        Metadata    = {
            'source'    : 'shipment-event-generator',
            'layer'     : 'speed',
            'batch'     : str(batch_num),
            'row_count' : str(len(events))
        }
    )
    return s3_key

# ── Main stream function ──────────────────────────────────────
def stream_events(total_events=500, delay_sec=0.3,
                  batch_size=50, save_to_s3=True):
    """
    Stream shipment events to Kafka + S3 speed layer
    total_events : total number of events to generate
    delay_sec    : pause between events (seconds)
    batch_size   : events per S3 batch file
    save_to_s3   : backup batches to S3 speed layer
    """
    print("=" * 55)
    print("  SupplyFlow Pro — Shipment Event Generator")
    print("=" * 55)
    print(f"\n  Total events : {total_events}")
    print(f"  Delay        : {delay_sec}s per event")
    print(f"  Kafka topic  : {KAFKA_TOPIC_SHIPMENTS}")
    print(f"  S3 backup    : {save_to_s3}\n")

    # Connect to Kafka
    print("🔌 Connecting to Kafka...")
    try:
        producer = create_producer()
        print("  ✅ Kafka connected!\n")
    except Exception as e:
        print(f"  ⚠️  Kafka unavailable: {e}")
        print("  ℹ️  Continuing with S3-only mode...\n")
        producer = None

    # Fetch initial weather
    print("🌤️  Fetching live weather from Open-Meteo...")
    weather = get_weather()
    print(f"  ✅ Weather  : {weather['condition']}")
    print(f"  🌡️  Temp     : {weather['temp_c']}°C")
    print(f"  💨 Wind     : {weather['wind_kmh']} km/h")
    print(f"  ⚠️  Delay risk: {weather['delay_risk']}\n")

    batch       = []
    batch_num   = 1
    sent_count  = 0
    delay_count = 0
    s3_files    = []

    print("🚀 Generating events...\n")

    for i in range(1, total_events + 1):

        # Refresh weather every 50 events
        if i % 50 == 0:
            weather = get_weather()
            print(f"  🌤️  Weather refresh → "
                  f"{weather['condition']} | "
                  f"{weather['temp_c']}°C")

        # Generate event
        event = generate_event(weather)

        # Send to Kafka (if available)
        if producer:
            try:
                producer.produce(
                    topic    = KAFKA_TOPIC_SHIPMENTS,
                    key      = event['carrier'],
                    value    = json.dumps(event).encode('utf-8'),
                    callback = delivery_report
                )
                producer.poll(0)
            except Exception:
                pass  # S3 is our reliable backup

        if event['status'] == 'DELAYED':
            delay_count += 1

        batch.append(event)
        sent_count += 1

        # Print progress every 50 events
        if i % 50 == 0:
            print(f"  📨 Progress: {sent_count:,}/{total_events} | "
                  f"Delayed: {delay_count} | "
                  f"Weather: {weather['condition']}")

        # Save batch to S3
        if save_to_s3 and len(batch) >= batch_size:
            s3_key = save_batch_to_s3(batch, batch_num)
            s3_files.append(s3_key)
            print(f"  ☁️  Batch {batch_num} → "
                  f"s3://{S3_SPEED_BUCKET}/{s3_key}")
            batch     = []
            batch_num += 1

        time.sleep(delay_sec)

    # Save remaining events
    if save_to_s3 and batch:
        s3_key = save_batch_to_s3(batch, batch_num)
        s3_files.append(s3_key)
        print(f"  ☁️  Final batch → "
              f"s3://{S3_SPEED_BUCKET}/{s3_key}")

    # Flush Kafka with timeout
    if producer:
        try:
            producer.flush(timeout=10)  # Wait max 10 seconds
        except Exception as e:
            print(f"  ⚠️  Kafka flush error (non-critical): {e}")

    # ── Summary ───────────────────────────────────────────────
    print(f"\n{'=' * 55}")
    print(f"🎉 Generation complete!")
    print(f"   Total events   : {sent_count:,}")
    print(f"   Delayed events : {delay_count}")
    print(f"   Delay rate     : "
          f"{delay_count/sent_count*100:.1f}%")
    print(f"   S3 files saved : {len(s3_files)}")
    print(f"   S3 location    : s3://{S3_SPEED_BUCKET}/")
    print(f"{'=' * 55}")

if __name__ == "__main__":
    try:
        stream_events(
            total_events = 200,    # Generate 200 events
            delay_sec    = 0.1,    # Delay between events
            batch_size   = 50,
            save_to_s3   = True
        )
    except KeyboardInterrupt:
        print("\n⚠️  Stream interrupted by user")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        raise