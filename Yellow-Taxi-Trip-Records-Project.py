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
    
    
    df.show()
    return df 
  
# perform transformations on the data to prepare for it be moved to s3 silver layer
def transform(df):
    pass

def load(df):
    pass

def main():
    spark = initialize_spark()
    load_to_bronze("01")
    #df = extract(spark, "JAN")
    #df = transform(df)
    spark.stop()


if __name__ == "__main__":
    main()
    
