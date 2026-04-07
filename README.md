## 🚀 AWS Lakehouse Pipeline (Iceberg + Hudi + CDC)

![AWS](https://img.shields.io/badge/AWS-Lakehouse-orange?logo=amazonaws)
![PySpark](https://img.shields.io/badge/PySpark-ETL-red?logo=apache-spark)
![Apache Iceberg](https://img.shields.io/badge/Apache-Iceberg-blue)
![Apache Hudi](https://img.shields.io/badge/Apache-Hudi-green)
![CDC](https://img.shields.io/badge/CDC-Incremental%20Processing-purple)
![Status](https://img.shields.io/badge/Project-Production%20Ready-brightgreen)

---

## 📌 Overview
This project demonstrates a **modern data lakehouse architecture** using:

- 🧊 Apache Iceberg (analytics & time travel)
- 🔥 Apache Hudi (upserts & CDC)
- 🔧 AWS Glue (ETL processing)
- 📂 Amazon S3 (data lake storage)
- 📊 Amazon Athena (serverless querying)

The pipeline ingests raw JSON data into S3, processes it using AWS Glue, and writes to both Apache Iceberg for analytics and Apache Hudi for CDC use cases. Iceberg enables **time travel queries**, while Hudi supports **incremental processing for downstream systems**.

---

## ⚡ Advanced Highlights

- 🔄 Implemented **MERGE-based upserts** using Apache Iceberg  
- 🧬 Built **Change Data Capture (CDC)** pipeline using Apache Hudi incremental queries  
- 🕒 Enabled **time travel queries** using Iceberg snapshots  
- ⚙️ Designed **idempotent ETL pipeline** handling late-arriving data  
- 📉 Optimized pipeline to avoid full data scans using incremental processing  
- 🧠 Compared **Iceberg vs Hudi** for analytics vs real-time workloads  

---

## 🧠 Key Insight

> This project demonstrates how modern lakehouse architectures unify batch and streaming paradigms by combining **Iceberg (analytics)** and **Hudi (real-time CDC)** on top of a shared S3 data lake.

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
Livin Vincent
