# NYC Yellow Taxi Data Pipeline

An end-to-end data engineering project using Python, PySpark, AWS, and Apache Airflow to process and analyze NYC Yellow Taxi trip records.

## Project Overview

The purpose of this project was to build a reusable and scalable data engineering pipeline utilizing real-world data, and the dataset I decided on was New York City Yellow Taxi trip records. The project focuses on data ingestion, cloud storage, distributed data processing, data quality, workflow automation, and SQL-based analytics.

The pipeline follows a traditional **Bronze, Silver, and Gold medallion architecture**.

This project originally started in my [Data Engineering repository](https://github.com/kamariban/data-engineering), where I used Pandas to explore, clean, and test the NYC Yellow Taxi trip records before transitioning to PySpark for large-scale data processing.

## Technologies Used

- **Languages:** Python, SQL
- **Data Processing:** PySpark, Pandas
- **Cloud Services:** AWS S3, Glue, Athena
- **AWS Tools:** Boto3, AWS CLI
- **Workflow Orchestration:** Apache Airflow
- **Data Storage:** Parquet
- **Development Tools:** Jupyter Notebook, Git, GitHub

## Data Source

[NYC Taxi and Limousine Commission Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

- NYC Yellow Taxi monthly trip records for 2026.
- Taxi zone lookup dataset containing 265 records.
- Monthly datasets to be processed through a reusable ETL pipeline.

**Project Status:** In active development, with January 2026 records successfully processed through the Silver and Gold layer.

## Medallion Architecture

### Bronze Layer

Stores original, unmodified data from the NYC Taxi and Limousine Commission.

- Stores raw trip records and taxi zone reference data in AWS S3.
- Preserves original datasets for future reprocessing.
- Catalogs raw datasets using AWS Glue.
- Supports SQL queries through AWS Athena.

### Silver Layer

Contains cleaned and validated trip records with additional calculated fields and location data.

- Performs data cleaning and transformations using PySpark.
- Handles missing values and removes duplicate records.
- Joins pickup and dropoff location information.
- Maps numerical payment codes to readable descriptions.
- Creates derived columns, including trip duration, average speed, and time-based features.
- Separates invalid records from valid records.
- Generates monthly JSON data quality reports.
- Stores processed datasets in AWS S3 using Parquet.

### Gold Layer 

Contains aggregated datasets designed to answer actionable business and analytical questions.

Aggregation ideas include:

- Daily and monthly trip volumes.
- Revenue by borough.
- Busiest pickup and dropoff locations.
- Average trip duration by location.
- Peak transportation hours.
- Most popular pickup and dropoff routes.
- Tipping behavior by payment type.
- Monthly revenue trends.

## Future Improvements
- Expand data validation checks and reports.
- Automate data downloads via web scraping from the NYC TLC website instead of ingesting from my local hard drive.
- Process the remaining months of 2026 and possibly even past years for yearly cross-analysis.
- Use Apache Airflow to schedule and manage pipeline runs.
- Add more complex queries and aggregations to the Gold layer.
  
