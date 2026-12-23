import pandas as pd
from pyspark.sql import SparkSession, functions as f
import os
import boto3
import json
import datetime as dt
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

#NYC Taxi Trips
file = "/Users/kamari/Documents/project_info/yellow_tripdata_2026-JAN.parquet"

data = pd.read_parquet(file)


df = pd.DataFrame(data)

#print(df.head())

print(df.columns)



def __init__(self, spark, input_path, output_path):
    self.spark = spark
    self.input_path = input_path
    self.output_path = output_path

def extract(self):
    pass

def transform(self, df):
    pass

def load(self, df):
    pass

def run(self):
    pass
