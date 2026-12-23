import pandas as pd
from pyspark.sql import SparkSession, functions as f
import os
import boto3
import json
import datetime as dt
from airflow.providers.amazon.aws.hooks.s3 import S3Hook




def initialize_spark():
      # initialize spark session 
    spark = SparkSession\
        .builder\
       .appName("Yellow Taxi Trip Records 2026")\
       .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.5.0")\
       .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
       .config("spark.hadoop.fs.s3a.aws.credentials.provider", "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider") \
       .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-2")\
        .getOrCreate()
              
# read data from s3 bronze
def extract(spark):
    pass

# perform transformations on the data to prepare for it be moved to s3 silver layer
def transform(df):
    pass

def load(df):
    pass

def main():
    spark = initialize_spark()
    df = extract(spark)
    df = transform(df)
    spark.stop()


if __name__ == "__main__":
    main()
    
