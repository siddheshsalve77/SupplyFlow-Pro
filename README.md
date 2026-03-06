# 🚚 SupplyFlow Pro — End-to-End AWS Data Engineering Pipeline

![Architecture](https://img.shields.io/badge/Architecture-Lambda-blue)
![AWS](https://img.shields.io/badge/Cloud-AWS-orange)
![PySpark](https://img.shields.io/badge/ETL-PySpark-red)
![Athena](https://img.shields.io/badge/Query-Athena-yellow)
![PowerBI](https://img.shields.io/badge/Dashboard-PowerBI-gold)
![Python](https://img.shields.io/badge/Python-3.12-green)
![Kafka](https://img.shields.io/badge/Streaming-Kafka-black)

---

## 📌 Project Overview

**SupplyFlow Pro** is a production-grade, end-to-end data engineering pipeline built on AWS that simulates a real-world supply chain analytics platform. It ingests data from multiple sources, processes it through a Medallion Architecture (Bronze → Silver → Gold), and delivers business KPIs through AWS Athena and a Power BI dashboard.

### 🎯 What This Project Demonstrates
- Real-world **Lambda Architecture** (Batch + Speed + Serving layers)
- **Medallion Architecture** on AWS S3 (Bronze → Silver → Gold)
- **Multi-source data ingestion** (REST API, Excel dataset, live event streaming)
- **PySpark ETL** transformations with data quality checks
- **Real-time weather enrichment** using Open-Meteo API
- **Serverless querying** with AWS Athena
- **Business intelligence dashboard** with Power BI

---

## 🏗️ Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                  │
│                                                                      │
│  📦 UCI Online Retail II    🚕 Chicago Taxi API    🚚 Shipment Events│
│     (Excel - 1M+ rows)       (REST API - 50K)      (Kafka + Weather) │
└──────────────┬──────────────────────┬──────────────────┬────────────┘
               │                      │                  │
               ▼                      ▼                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    INGESTION LAYER (Python)                          │
│                                                                      │
│   uci_retail_ingest.py    chicago_api_ingest.py   shipment_         │
│   (pandas + pyarrow)      (requests + boto3)      event_generator.py│
└──────────────┬──────────────────────┬──────────────────┬────────────┘
               │                      │                  │
               ▼                      ▼                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                  🥉 BRONZE LAYER — S3 Raw Storage                    │
│                                                                      │
│   s3://supplyflow-bronze-siddh/uci/orders/YYYY/MM/DD/              │
│   s3://supplyflow-bronze-siddh/chicago/trips/YYYY/MM/DD/           │
│   s3://supplyflow-speed-siddh/shipments/events/YYYY/MM/DD/HH/      │
│                                                                      │
│   Format: Parquet + Snappy compression                              │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               ▼  PySpark ETL (bronze_to_silver.py)
┌─────────────────────────────────────────────────────────────────────┐
│                  🥈 SILVER LAYER — Cleaned & Typed                   │
│                                                                      │
│   s3://supplyflow-silver-siddh/orders/          (996,514 rows)      │
│   s3://supplyflow-silver-siddh/trips/           (50,000 rows)       │
│   s3://supplyflow-silver-siddh/shipments/       (200 rows)          │
│                                                                      │
│   ✅ Null handling  ✅ Type casting  ✅ Deduplication               │
│   ✅ Price bands    ✅ Distance bands ✅ Partitioning               │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               ▼  PySpark ETL (silver_to_gold.py)
┌─────────────────────────────────────────────────────────────────────┐
│                  🥇 GOLD LAYER — Business KPI Tables                 │
│                                                                      │
│   s3://supplyflow-gold-siddh/carrier_performance/                   │
│   s3://supplyflow-gold-siddh/zone_demand/                           │
│   s3://supplyflow-gold-siddh/delay_root_cause/                      │
│   s3://supplyflow-gold-siddh/monthly_otd/                           │
│   s3://supplyflow-gold-siddh/product_revenue/                       │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                  SERVING LAYER                                       │
│                                                                      │
│   AWS Athena (SQL queries on S3)  →  Power BI Dashboard             │
│   supplyflow_db.carrier_performance                                  │
│   supplyflow_db.zone_demand                                          │
│   supplyflow_db.monthly_otd                                          │
│   supplyflow_db.product_revenue                                      │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 📊 Data Sources

| Source | Type | Volume | Description |
|--------|------|--------|-------------|
| UCI Online Retail II | Excel (.xlsx) | 1,067,371 rows | UK e-commerce transactions 2009–2011 |
| Chicago Taxi & Rideshare | REST API (Socrata) | 50,000 rows | City of Chicago open data portal |
| Shipment Event Generator | Synthetic + Live Weather | 200+ events | Custom generator with Open-Meteo API |

---

## 🛠️ Tech Stack

| Category | Technology |
|----------|------------|
| Cloud | AWS (S3, Athena, IAM, Glue) |
| Language | Python 3.12 |
| ETL | PySpark 3.5.1 |
| Streaming | Apache Kafka (Docker) |
| File Format | Apache Parquet + Snappy |
| Query Engine | AWS Athena (Presto SQL) |
| Dashboard | Microsoft Power BI |
| Weather API | Open-Meteo (free, no key) |
| Infrastructure | boto3, pyarrow, pandas |

---

## 📁 Project Structure

```
supplyflow-pro/
│
├── 01_ingestion/
│   ├── config.py                    # Central config (buckets, topics, API URLs)
│   ├── uci_retail_ingest.py         # UCI Excel → S3 Bronze
│   ├── chicago_api_ingest.py        # Chicago REST API → S3 Bronze
│   ├── shipment_event_generator.py  # Synthetic events + weather → Kafka + S3
│   └── kinesis_producer.py          # Kafka producer (confluent-kafka)
│
├── 02_lambda/
│   └── (Lambda functions for future automation)
│
├── 03_glue_etl/
│   ├── bronze_to_silver.py          # PySpark: Bronze → Silver transformation
│   └── silver_to_gold.py            # PySpark/Pandas: Silver → Gold KPI tables
│
├── 04_athena/
│   ├── create_tables.sql            # DDL for all Gold tables
│   ├── carrier_kpi.sql              # Carrier performance queries
│   ├── zone_demand.sql              # Zone heatmap queries
│   └── product_revenue.sql          # Product revenue queries
│
├── 05_infrastructure/
│   ├── s3_buckets.py                # S3 bucket creation script
│   └── glue_databases.py            # Glue catalog setup
│
├── 06_monitoring/
│   └── cloudwatch_alerts.py         # CloudWatch metrics + SNS alerts
│
├── data/
│   └── raw/
│       └── uci/                     # Local UCI Excel file
│
├── verify_s3.py                     # Quick S3 bucket verification
├── docker-compose.yml               # Kafka + Kafka UI setup
├── requirements.txt                 # Python dependencies
├── .env.example                     # Environment variables template
└── README.md                        # This file
```

---

## 🚀 Quick Start

### Prerequisites
- Python 3.12+
- Java 11 (for PySpark)
- Docker Desktop
- AWS Account (Free Tier)
- Power BI Desktop

### 1. Clone the Repository
```bash
git clone https://github.com/yourusername/supplyflow-pro.git
cd supplyflow-pro
```

### 2. Install Dependencies
```bash
pip install boto3 pandas pyarrow requests openpyxl pyspark==3.5.1 confluent-kafka
```

### 3. Configure AWS
```bash
aws configure
# Enter: Access Key, Secret Key, Region (ap-south-1), Output (json)
```

### 4. Create S3 Buckets
```bash
python 05_infrastructure/s3_buckets.py
```

### 5. Start Kafka
```bash
docker-compose up -d
```

### 6. Run Ingestion
```bash
# Ingest UCI retail data
python 01_ingestion/uci_retail_ingest.py

# Ingest Chicago taxi data
python 01_ingestion/chicago_api_ingest.py

# Generate shipment events
python 01_ingestion/shipment_event_generator.py
```

### 7. Run ETL Pipeline
```bash
# Bronze → Silver
python 03_glue_etl/bronze_to_silver.py

# Silver → Gold
python 03_glue_etl/silver_to_gold.py
```

### 8. Verify All Data
```bash
python verify_s3.py
```

---

## 📈 Pipeline Results

### Data Volume
| Layer | Dataset | Rows | Size |
|-------|---------|------|------|
| Bronze | UCI Orders | 1,047,877 | 6.6 MB |
| Bronze | Chicago Trips | 50,000 | 2.5 MB |
| Speed | Shipment Events | 200 | 39 KB |
| Silver | Clean Orders | 996,514 | 7.9 MB |
| Silver | Clean Trips | 50,000 | 2.5 MB |
| Silver | Clean Shipments | 200 | 20 KB |
| Gold | Carrier KPIs | 5 | 6.9 KB |
| Gold | Zone Demand | 1,247 | 53.9 KB |
| Gold | Product Revenue | 4,632 | 521 KB |
| Gold | Monthly OTD | 5 | 5.7 KB |

### ETL Performance
| Job | Input Rows | Output Rows | Duration |
|-----|-----------|-------------|----------|
| Bronze → Silver (UCI) | 1,047,877 | 996,514 | ~45s |
| Bronze → Silver (Chicago) | 50,000 | 50,000 | ~15s |
| Silver → Gold (all) | 1,046,714 | 5 tables | ~49s |

---

## 🗄️ S3 Bucket Structure

```
supplyflow-bronze-siddh/          # Raw data landing zone
├── uci/orders/2026/03/05/
│   └── online_retail.parquet     # 6.6 MB — 1M+ rows
└── chicago/trips/2026/03/05/
    └── batch_0001.parquet        # 2.5 MB — 50K rows

supplyflow-silver-siddh/          # Cleaned & typed data
├── orders/2026/03/05/
│   └── data.parquet              # 7.9 MB — 996K rows
├── trips/2026/03/05/
│   └── data.parquet              # 2.5 MB — 50K rows
└── shipments/2026/03/05/
    └── data.parquet              # 20 KB — 200 rows

supplyflow-gold-siddh/            # Business KPI tables
├── carrier_performance/
│   └── data.parquet              # OTD%, delay rate by carrier
├── zone_demand/
│   └── data.parquet              # Trip volume by pickup/dropoff zone
├── monthly_otd/
│   └── data.parquet              # Monthly on-time delivery trend
├── product_revenue/
│   └── data.parquet              # Top products by revenue
└── delay_root_cause/
    └── data.parquet              # Delays by weather x carrier x zone

supplyflow-speed-siddh/           # Real-time streaming events
└── shipments/events/2026/03/05/10/
    ├── batch_0001.parquet        # Live shipment events
    ├── batch_0002.parquet
    ├── batch_0003.parquet
    └── batch_0004.parquet

supplyflow-athena-siddh/          # Athena query results
└── results/                      # SQL query output cache
```

---

## 🔍 AWS Athena Queries

### Carrier Performance
```sql
SELECT carrier, weather,
       total_shipments,
       on_time_rate_pct,
       delay_rate_pct,
       avg_delay_hours
FROM supplyflow_db.carrier_performance
ORDER BY total_shipments DESC;
```

### Top Revenue Products
```sql
SELECT description, country,
       order_count,
       total_revenue,
       unique_customers
FROM supplyflow_db.product_revenue
ORDER BY total_revenue DESC
LIMIT 10;
```

### Zone Demand Heatmap
```sql
SELECT pickup_community_area,
       dropoff_community_area,
       trip_count,
       total_revenue
FROM supplyflow_db.zone_demand
ORDER BY trip_count DESC
LIMIT 20;
```

### Monthly OTD Trend
```sql
SELECT event_year, event_month,
       carrier, otd_pct,
       total_shipments
FROM supplyflow_db.monthly_otd
ORDER BY event_year, event_month;
```

---

## 🌤️ Weather Enrichment

Shipment events are enriched with **real-time weather data** from the Open-Meteo API (free, no API key required):

```python
# Weather conditions mapped to delay risk
STORM  → weathercode >= 80 → HIGH delay risk
SNOW   → weathercode >= 70 → MEDIUM delay risk
RAIN   → weathercode >= 60 → MEDIUM delay risk
CLEAR  → weathercode < 60  → LOW delay risk
```

Weather data refreshes every 50 events during generation, creating realistic correlations between weather conditions and shipment delays.

---

## 📊 Power BI Dashboard

### Connection Setup
1. Open Power BI Desktop
2. Get Data → ODBC
3. Connection string:
```
Driver={Amazon Athena ODBC (x64)};
AwsRegion=ap-south-1;
S3OutputLocation=s3://supplyflow-athena-siddh/results/;
Schema=supplyflow_db;
```

### Dashboard Pages

| Page | Visuals | Data Source |
|------|---------|-------------|
| Carrier Performance | Bar chart OTD%, KPI cards, delay gauge | carrier_performance |
| Zone Demand | Heatmap, top routes table, revenue by zone | zone_demand |
| Product Revenue | Top 10 products bar, revenue by country, price band donut | product_revenue |
| Monthly OTD Trend | Line chart, carrier comparison, SLA breach indicator | monthly_otd |

---

## ⚙️ Configuration

All settings are centralized in `01_ingestion/config.py`:

```python
# AWS Settings
AWS_REGION = 'ap-south-1'

# S3 Buckets
S3_BRONZE_BUCKET   = 'supplyflow-bronze-siddh'
S3_SILVER_BUCKET   = 'supplyflow-silver-siddh'
S3_GOLD_BUCKET     = 'supplyflow-gold-siddh'
S3_SPEED_BUCKET    = 'supplyflow-speed-siddh'
S3_ATHENA_BUCKET   = 'supplyflow-athena-siddh'

# Kafka
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
KAFKA_TOPIC_SHIPMENTS   = 'supplyflow-shipments'

# Weather API (Open-Meteo — free, no key)
WEATHER_API_URL = 'https://api.open-meteo.com/v1/forecast'
WEATHER_LAT     = 41.85   # Chicago
WEATHER_LON     = -87.65
```

---

## 🔒 Security Notes

- AWS credentials stored in `~/.aws/credentials` (never hardcoded)
- IAM user `supplyflow-dev` has least-privilege permissions
- No secrets committed to Git (`.env.example` provided)
- S3 buckets are private (no public access)

---

## 🐳 Docker Setup

```yaml
# docker-compose.yml
services:
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports:
      - "8081:8080"
    environment:
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
```

Access Kafka UI at: `http://localhost:8081`

---

## 📦 Python Dependencies

```
boto3==1.42.42          # AWS SDK
pandas==2.3.3           # Data manipulation
pyarrow==23.0.0         # Parquet read/write
pyspark==3.5.1          # Distributed processing
requests==2.32.5        # HTTP client
openpyxl==3.1.5         # Excel reading
confluent-kafka         # Kafka producer
```

---

## 🗺️ Roadmap / Future Enhancements

- [ ] Apache Airflow DAG for scheduled pipeline runs
- [ ] AWS Lambda for event-driven ingestion triggers
- [ ] Real-time Kafka → Athena streaming connector
- [ ] AWS CloudWatch monitoring + SNS email alerts
- [ ] CI/CD pipeline with GitHub Actions
- [ ] Infrastructure as Code with Terraform
- [ ] ML model for delay prediction (SageMaker)

---

## 👨‍💻 Author

**Siddhesh Salve**
- Built as a portfolio project demonstrating AWS Data Engineering skills
- Architecture: Lambda Architecture + Medallion Architecture
- Domain: Supply Chain / Logistics Analytics

---

## 📄 License

MIT License — feel free to use this project as a template for your own data engineering portfolio.

---

## 🙏 Data Sources & Credits

- **UCI Machine Learning Repository** — Online Retail II Dataset
- **City of Chicago** — Taxi & Rideshare open data (Socrata API)
- **Open-Meteo** — Free weather API (no key required)
- **Apache Kafka** — Confluent Community Edition
- **AWS** — Free Tier services used throughout