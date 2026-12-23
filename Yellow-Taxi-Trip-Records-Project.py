import pandas as pd
from pyspark.sql import SparkSession, functions as f
import os
import json
import datetime as dt
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import subprocess
import boto3
import os
import subprocess
import calendar




# initialize spark session 
def initialize_spark():
    spark = SparkSession\
        .builder\
       .appName("Yellow Taxi Trip Records 2026")\
       .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.5.0")\
       .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
       .config("spark.hadoop.fs.s3a.aws.credentials.provider", "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider") \
       .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-2")\
        .getOrCreate()
        
    return spark
              
              
# extract raw taxi trip data from local files, and load to s3 (months are labelled 01,02,03, etc.) 
def load_to_bronze(year, month):
    local_file_path = f"/Users/kamari/Documents/project_info/yellow_tripdata_{year}-{month}.parquet"
    s3_path = f"s3://nyc-yellow-taxi-trip-records-2026/bronze/yellow-taxi/yellow_tripdata_{year}-{month}.parquet"
    month_year = f"{calendar.month_name[int(month)]} {year}"

    # check if local file exists
    if not os.path.exists(local_file_path):
        print(f"Local file for {month_year} does not exist.")
        return

    # check if file already exists in S3
    result = subprocess.run(
        ["aws", "s3", "ls", s3_path],
        capture_output=True,
        text=True
    )
    if result.stdout:
        print(f"{month_year} already exists in S3. Skipping upload.")
        return
    # upload to S3
    subprocess.run(
        ["aws", "s3", "cp", local_file_path, s3_path],
        check=True
    )

    print(f"Successfully uploaded {month_year} to S3.")

# read data from s3 bronze
def extract(spark, month):
    file_path = f"s3a://nyc-yellow-taxi-trip-records-2026/bronze/yellow-taxi/yellow_tripdata_2026-{month}.parquet"    
    df = spark.read.parquet(file_path)
    taxi_zone_file_path = f"s3a://nyc-yellow-taxi-trip-records-2026/bronze/taxi-zones/taxi_zone_lookup.csv"
    taxi_zone_df =  spark.read.csv(taxi_zone_file_path,header=True, inferSchema=True)
    return df, taxi_zone_df 
  
# join taxi zone lookup with cleaned taxi records
def joins(df, taxi_zone_df):

    # remove unnecessary column from taxi zone
    cleaned_taxi_zones = taxi_zone_df.drop("service_zone")

    # create pickup and dropoff lookup dataframes
    pickup_zones = cleaned_taxi_zones.withColumnsRenamed({
        "LocationID": "PULocationID",
        "Borough": "pickup_borough",
        "Zone": "pickup_zone"
    })

    dropoff_zones = cleaned_taxi_zones.withColumnsRenamed({
        "LocationID": "DOLocationID",
        "Borough": "dropoff_borough",
        "Zone": "dropoff_zone"
    })

    # join taxi zone dataframes
    combined_df = (df.join(
        pickup_zones,
        on="PULocationID",
        how="left"
    ).join(
        dropoff_zones,
        on="DOLocationID",
        how="left"
    ))

    return combined_df
    
    
# perform transformations on the data to prepare for it be moved to s3 silver layer
def transform(df):
    pass

def load(df):
    pass

def main():
    spark = initialize_spark()
    year = "2026"
    month = "01"

    load_to_bronze(year, month)

    # extract Bronze data and taxi lookup zones dataset
    df, taxi_zone_df = extract(spark, month)

    # join taxi zones and transform
    combined_df = joins(df, taxi_zone_df)
 
    spark.stop()


if __name__ == "__main__":
    main()
