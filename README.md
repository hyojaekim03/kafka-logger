## Project Description

A Kafka-backed distributed logging pipeline that simulates multi-service log production and fans messages out to three independent consumers: a colorized console printer, a per-service rotating file
  sink (WARNING+ only), and a SQLite database sink — all running concurrently via separate consumer groups.

## Here's the full runbook for this project:

  Prerequisites

  ### Install dependencies
  pip install -r requirements.txt

  You also need Docker for Kafka.

  ---
  ### Step 1 — Start Kafka

  docker compose up -d

  This starts a single-broker Kafka cluster in KRaft mode (no Zookeeper) on localhost:9092.

  ### Step 2 — Create the topic (run once)

  python setup_topic.py
  
  Creates the application-logs topic with 3 partitions (one per service).

  ### Step 3 — Start the consumers (each in its own terminal)

  Console sink — pretty-prints all logs with colors:
  cd consumers && python console.py

  File sink — writes WARNING+ logs to logs/<service>.log:
  cd consumers && python file_sink.py
  
  DB sink — stores all logs to logs.db (SQLite):
  cd consumers && python db_sink.py
  
  ### Step 4 — Run the producer

  In a separate terminal, simulate log traffic:
  python producer.py         # default: 1 log every 0.5s
  python producer.py 0.1     # faster: 10 logs/sec
  
  ### Step 5 — Query the SQLite DB (optional)

  python query_logs.py       # if this file has a main block

  Or open directly:
  sqlite3 logs.db "SELECT service, level, message FROM logs ORDER BY ts DESC LIMIT 20;"

  ---
  Summary of what's running: Producer → Kafka topic (3 partitions) → 3 independent consumer groups each reading all messages. The console/file/db sinks will all receive the same log stream
  simultaneously because they use different group_id values.