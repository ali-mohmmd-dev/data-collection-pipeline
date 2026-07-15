# NewsAPI Pipeline - AI Articles ETL

## 📋 Overview

A robust ETL (Extract, Transform, Load) pipeline that fetches articles about **"Artificial Intelligence"** from the NewsAPI, processes them, stores in PostgreSQL with deduplication, and exports to CSV.

### Key Features

| Feature | Description |
|---------|-------------|
| ✅ **Data Extraction** | Fetches 100+ articles from the last 7 days |
| ✅ **Pagination** | Automatically handles multiple API pages |
| ✅ **Data Cleaning** | Handles missing values, truncates text, standardizes dates |
| ✅ **Deduplication** | Prevents duplicate articles using URL-based deduplication |
| ✅ **Data Storage** | Stores in PostgreSQL with proper schema and indexes |
| ✅ **CSV Export** | Exports clean, analysis-ready CSV files |
| ✅ **Logging** | Comprehensive logging to file and console |
| ✅ **Error Handling** | Graceful handling of rate limits, timeouts, connection failures |

---

## 🚀 Quick Start

### Prerequisites

- Python 3.8+
- PostgreSQL 12+
- NewsAPI key (free tier available)

### Installation

bash

# 1. Clone the repository
git clone https://github.com/yourusername/newsapi-pipeline.git
cd newsapi-pipeline

# 2. Install dependencies
pip install -r requirements.txt

# 3. Create .env file
cp .env.example .env
# Edit .env with your credentials

# 4. Create database and schema
createdb newsdb
psql -d newsdb -f schema.sql

# 5. Run the pipeline
python pipeline.py
