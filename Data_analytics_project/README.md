# 🚲 Cyclistic Bike-Share Analytics — Google Data Analytics Capstone

A distributed data pipeline and analysis project built with **Apache Spark (Scala)**, designed to process large-scale bike-share trip data as part of the **Google Data Analytics Professional Certificate** capstone case study.

---

##  Overview

This project analyzes **Cyclistic** bike-share trip data to uncover behavioral differences between **casual riders** and **annual members**, with the goal of informing a data-driven marketing strategy to convert casual users into long-term members.

The pipeline runs entirely on a distributed stack (Spark + Hive + HDFS), making it scalable to handle millions of trip records efficiently.

---

##  What It Does

### 1. Data Ingestion
- Dynamically reads and merges daily CSV trip files based on the current date using `spark.read` with `mergeSchema` enabled
- This allows the pipeline to handle evolving schemas across files without manual intervention

### 2. Data Cleaning & Transformation
- **Timestamp parsing**: converts raw string dates (`started_at`, `ended_at`) into proper `TimestampType` using `to_timestamp()`
- **Ride duration**: converts `ride_length` from `HH:mm:ss` string format into seconds using `unix_timestamp()` for numerical analysis
- **Feature engineering**: adds the following derived columns:
  - `start_hour`: hour of the day the ride started (0–23)
  - `date`: formatted date string (`yyyy-MM-dd`)
  - `month` / `year`: extracted from the start timestamp
  - `days_of_week`: human-readable day name mapped via a custom UDF (e.g., `1 → Sunday`)
  - `day_type`: classifies each ride as `Weekday` or `Weekend`
  - `season`: maps month to meteorological season (`Winter`, `Spring`, `Summer`, `Fall`) via UDF

### 3. Exploratory Checks
- Verifies unique values in `rideable_type` and `member_casual` columns
- Checks for invalid ride lengths (negative values)
- Generates a statistical summary using `.describe()`

### 4. Aggregated Analysis
All analyses compare **casual riders vs. annual members** across multiple dimensions:

| Analysis | Dimensions |
|---|---|
| Ride count | By member type |
| Ride count | By member type & season |
| Ride length stats (count, mean, min, max, median) | Overall |
| Ride length stats | By member type |
| Ride length stats | By member type & weekday |
| Ride length stats | By member type & day type (weekday/weekend) |
| Ride length stats | By member type & month |
| Ride length stats | By member type, day type & hour |
| Ride length stats | By member type, month & hour |
| Ride length stats | By member type & bike type |

> Median is computed using `percentile_approx()`, a Spark approximation function optimized for large datasets.

### 5. Data Persistence
All result DataFrames are written as **ORC-formatted Hive tables** in append mode under the `data_analytics_project` database, making them ready for downstream BI tools.

---


## Output Hive Tables

| Table Name | Description |
|---|---|
| `member_casual_count` | Ride count by member type |
| `member_casual_season_count` | Ride count by member type and season |
| `ride_length_statistics` | Overall ride length stats |
| `member_ride_length_statistics` | Ride length stats by member type |
| `member_ride_length_by_weekday` | Stats by member type and weekday |
| `member_ride_length_by_week` | Stats by member type and day type |
| `member_ride_length_by_month` | Stats by member type and month |
| `member_ride_length_by_hour` | Stats by member type, day type, and hour |
| `member_ride_length_by_month_hour` | Stats by member type, month, and hour |
| `member_ride_length_statistics_by_ride` | Stats by member type and bike type |

---

## 📊 Data Source

Trip data provided by **Motivate International Inc.** (Divvy bikes) under their public license, made available for the Google Data Analytics Certificate capstone:

🔗 [https://divvy-tripdata.s3.amazonaws.com/index.html](https://divvy-tripdata.s3.amazonaws.com/index.html)

---

##  How to Run

1. Ensure a Spark + Hive environment is configured with HDFS access
2. Place the CSV trip files under `/data_analytics_project/data/` with date-prefixed filenames
3. Create the Hive database: `CREATE DATABASE data_analytics_project;`
4. Build and submit the Spark job:
```bash
spark-submit --class Main --master yarn your-jar-file.jar
```

