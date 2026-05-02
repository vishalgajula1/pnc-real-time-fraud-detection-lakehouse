# pnc-real-time-fraud-detection-lakehouse

Real-time fraud detection lakehouse built with PySpark Structured Streaming and Delta Lake. The project simulates credit card transactions, processes them through a Bronze-Silver-Gold data architecture, and generates fraud alerts with normalized risk scoring.

## Project Overview

This project simulates a production-grade banking fraud detection system for credit card transactions.

The pipeline detects:

- High transaction amount
- Different country within a short time window
- Too many transactions in 1 minute

## Architecture

![Architecture](architecture.png)

## Repository Structure

```text
pnc-real-time-fraud-detection-lakehouse/
|
├── data/
│   ├── sample_transactions.csv
|
├── producer/
│   ├── transaction_simulator.py
|
├── streaming/
│   ├── fraud_streaming_job.py
|
├── transformations/
│   ├── fraud_rules.py
|
├── storage/
│   ├── delta_tables/
|
├── notebooks/
│   ├── analysis.ipynb
|
├── README.md
├── architecture.png
```

## Lakehouse Layers

| Layer | Purpose | Output |
| --- | --- | --- |
| Bronze | Raw transaction events from the simulator or Kafka/Event Hubs | `storage/delta_tables/bronze_transactions` |
| Silver | Cleaned and typed transaction records | `storage/delta_tables/silver_transactions` |
| Gold | Fraud alerts with rule flags and risk score | `storage/delta_tables/gold_fraud_alerts` |

## Data Fields

Each transaction includes:

- `user_id`
- `amount`
- `location`
- `timestamp`
- `merchant`

## Fraud Rules

| Rule | Logic | Score Weight |
| --- | --- | --- |
| High transaction amount | `amount >= 1000` | `0.45` |
| Different country within short time | More than one country for a user in 10 minutes | `0.35` |
| Too many transactions in 1 min | At least 5 transactions for a user in 1 minute | `0.20` |

The final `risk_score` is capped between `0` and `1`.

## Local Setup

Prerequisites:

- Python 3.10+
- Java 17 or Java 21 for Spark local mode

Install dependencies:

```bash
pip install pyspark delta-spark kafka-python
```

Generate local streaming transactions:

```bash
python producer/transaction_simulator.py --count 100 --delay 0.5
```

Run the Structured Streaming job in another terminal:

```bash
python streaming/fraud_streaming_job.py --source file
```

For Kafka or Azure Event Hubs-compatible streaming:

```bash
python producer/transaction_simulator.py \
  --bootstrap-servers localhost:9092 \
  --topic credit-card-transactions

python streaming/fraud_streaming_job.py \
  --source kafka \
  --bootstrap-servers localhost:9092 \
  --topic credit-card-transactions
```

## Gold Fraud Alert Output

The Gold Delta table contains:

- `user_id`
- `amount`
- `location`
- `event_time`
- `merchant`
- `risk_score`
- `fraud_reasons`
- `high_amount_flag`
- `rapid_country_change_flag`
- `velocity_flag`

## LinkedIn Project Description

Built a real-time fraud detection data pipeline using Azure Databricks and PySpark.

✔ Processed streaming transaction data using Structured Streaming  
✔ Implemented rule-based fraud detection logic  
✔ Designed Bronze-Silver-Gold Delta Lake architecture  
✔ Generated real-time fraud alerts with risk scoring  

This project simulates a production-grade banking fraud detection system.

GitHub: https://github.com/vishalgajula1/pnc-real-time-fraud-detection-lakehouse

#DataEngineering #Azure #Databricks #Streaming #FraudDetection
