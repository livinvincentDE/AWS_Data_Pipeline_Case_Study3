# 🚀 AWS Lakehouse Pipeline (Iceberg + Hudi + CDC)

## 📌 Overview
This project demonstrates a modern data lakehouse architecture using:
- Apache Iceberg (analytics)
- Apache Hudi (upserts & CDC)
- AWS Glue (ETL)
- Amazon S3 (storage)
- Amazon Athena (querying)

The pipeline ingests raw JSON data into S3, processes it using AWS Glue, and writes to both Apache Iceberg for analytics and Apache Hudi for CDC use cases. Iceberg enables time travel queries via Athena, while Hudi supports incremental processing for downstream systems.
---

## 🏗️ Architecture
S3 → Glue → Iceberg / Hudi → Athena

                 🚀 AWS Lakehouse Pipeline (Iceberg + Hudi + CDC)

                        ┌──────────────────────┐
                        │   📂 Raw Data (S3)   │
                        │  raw/orders/*.json   │
                        └─────────┬────────────┘
                                  │
                    ┌─────────────▼─────────────┐
                    │   🔧 AWS Glue ETL Jobs     │
                    │  (PySpark Processing)     │
                    └───────┬─────────┬────────┘
                            │         │
            ┌───────────────▼───┐   ┌─▼────────────────┐
            │ 🧊 Apache Iceberg │   │ 🔥 Apache Hudi    │
            │ (Analytics Layer) │   │ (CDC / Upserts)   │
            └─────────┬────────┘   └─────────┬─────────┘
                      │                      │
        ┌─────────────▼────────────┐   ┌────▼─────────────┐
        │ 🕒 Time Travel Queries    │   │ ⚡ Incremental CDC │
        │ Snapshot-based reads     │   │ Commit-based read │
        └─────────────┬────────────┘   └────────┬─────────┘
                      │                         │
              ┌───────▼────────┐        ┌───────▼────────┐
              │ 📊 Athena       │        │ 📂 CDC Output   │
              │ Query Engine    │        │ (Downstream)    │
              └────────────────┘        └────────────────┘
---

## 🔥 Features
- Incremental data processing (CDC)
- MERGE-based upserts (Iceberg)
- Real-time style updates (Hudi)
- Time travel queries
- Partitioned data lake

---

## 🛠️ Tech Stack
- AWS Glue
- Amazon S3
- Athena
- Apache Iceberg
- Apache Hudi
- PySpark

---

## 🚀 How to Run
1. Upload raw data to S3
2. Run Glue ETL job
3. Query using Athena

---

## 💥 Key Learnings
- Lakehouse architecture design
- CDC pipelines
- Iceberg vs Hudi comparison

---

## 👨‍💻 Author
Your Name
