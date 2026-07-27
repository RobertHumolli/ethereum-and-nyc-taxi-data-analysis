# ETHEREUM-AND-NYC-TAXI-DATA-ANALYSIS
# Big Data Analytics: NYC Taxi & Ethereum Blockchain Processing with PySpark

This repository contains PySpark and GraphFrames pipelines for large-scale data ingestion, ETL, aggregation, and graph network analysis on two primary datasets: NYC Taxi Trip Data (Yellow and Green) and Ethereum Blockchain Data (Blocks and Transactions).

---

## Project Architecture & Data Pipelines

### Part 1: NYC Yellow Taxi Data Analysis (`Task_2.py`)
* **Data Ingestion & Filtering:** 
  * Loaded multi-month 2023 Yellow Taxi trip datasets and merged them with `taxi_zone_lookup.csv`.
  * Filtered high-fare short-distance anomalies (fare > $50 with trip distance < 1 mile) across specific date ranges.
* **Metadata Enrichment & Spatial Joins:** 
  * Performed dual `LEFT JOIN` operations on Pickup Location ID (`PULocationID`) and Dropoff Location ID (`DOLocationID`) to enrich trips with borough, zone, and service zone metadata.
* **Route & Tipping Behavior Metrics:** 
  * Aggregated trips by constructed route (`Pickup_Borough to Dropoff_Borough`) and month.
  * Computed metrics including total tips, passenger counts, and average tip per passenger.
  * Identified routes with zero tips and highlighted top-earning routes.

---

### Part 2: Ethereum Blockchain Analysis (`Task_3.py`)
* **Blockchain Ingestion & Schema Parsing:** 
  * Ingested `blocks.csv` and `transactions.csv` datasets into PySpark DataFrames.
* **Miner Economics:** 
  * Grouped block creation by miner address to evaluate total block size contributions and determine the top 10 mining entities.
* **Time-Series Network Growth (September 2015):** 
  * Converted raw UNIX timestamps to daily calendar dates.
  * Joined transaction and block logs to measure daily block counts and active unique senders (`from_address`).
* **Transaction Fee Metrics (October 2015):** 
  * Calculated total daily transaction fees in wei ($\text{gas} \times \text{gas\_price}$) for initial transactions (`transaction_index == 0`).
  * Aggregated and exported daily transaction fee metrics to S3 for time-series visualisation.

---

### Part 3: NYC Green Taxi Graph Analytics (`Task_4.py`)
* **Graph Structure Construction:**
  * Built a directed network graph using GraphFrames, mapping Taxi Zones as vertices (`id`, `Borough`, `Zone`, `service_zone`) and trip journeys as directed edges (`PULocationID` -> `DOLocationID`).
* **Intra-Borough Flow Analysis:**
  * Filtered graph triplets to compute connection frequencies for trips originating and terminating within the same borough and service zone.
* **Shortest Path & Centrality Algorithms:**
  * **Shortest Paths:** Calculated distance matrices to landmark location `id: 1`.
  * **PageRank:** Evaluated network node importance and traffic hubs by running PageRank (`resetProbability = 0.17`, `tol = 0.01`).

---

## Tech Stack
* **Engine:** Apache Spark / PySpark (DataFrame API & SQL Functions)
* **Graph Engine:** GraphFrames (`graphframes:0.8.2-spark3.2-s_2.12`)
* **Storage / Cloud:** AWS S3 / Hadoop S3A file system
