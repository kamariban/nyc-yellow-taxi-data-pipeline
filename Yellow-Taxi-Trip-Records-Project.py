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
def transform(df, taxi_zone_df):
    # remove and rename unnecessary columns and replace null values
    cleaned_month_df = joins(df, taxi_zone_df)
    cleaned_month_df = cleaned_month_df.drop('store_and_fwd_flag', 'improvement_surcharge')
    cleaned_month_df = cleaned_month_df.withColumnsRenamed({"tpep_pickup_datetime": "pickup_datetime", "tpep_dropoff_datetime" : "dropoff_datetime", "extra" : "extra_charges", "trip_distance" : "trip_distance_miles", "payment_type":"payment_type_code"})
    cleaned_month_df = cleaned_month_df.fillna(0, subset = ['passenger_count'])
   

    # reordered columns for easier reading
    cleaned_month_df = cleaned_month_df.select(
        "VendorID",
        "pickup_datetime",
        "dropoff_datetime",
        "passenger_count",
        "trip_distance_miles",
        "PULocationID",
        "pickup_borough",
        "pickup_zone",
        "DOLocationID",
        "dropoff_borough",
        "dropoff_zone",
        "RatecodeID",
        "payment_type_code",
        "fare_amount",
        "extra_charges",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "congestion_surcharge",
        "Airport_fee",
        "cbd_congestion_fee",
        "total_amount"
    )
        
    cleaned_month_df = cleaned_month_df.withColumn("payment_type_code", f.col("payment_type_code").cast('string'))\
            .replace({"0":"Flex Fare Trip/0", "1":"Credit Card/1", "2":"Cash/2", "3":"No charge/3" ,"4":"Dispute/4", "5":"Unknown/5" ,"6":"Voided trip/6"},subset= ["payment_type_code"])
    
    cleaned_month_df
       
    return cleaned_month_df

# final data validation to remove duplicate and impossible/invalid records
def validate_taxi_records(df, year, month):
    year = int(year)
    month = int(month)
    # check if dataset is empty
    if df.isEmpty():
        raise ValueError("Dataset is empty")

    # remove duplicate records
    validated_df = df.dropDuplicates()

    # conditions for invalid records
    invalid_records = f.when(
        # check for missing pickup and dropoff timestamps
        f.col("pickup_datetime").isNull() |
        f.col("dropoff_datetime").isNull() |
        # check if dropoff occurs before or at pickup
        (f.col("dropoff_datetime") <= f.col("pickup_datetime")) |
        f.col("trip_distance_miles").isNull() |
        # check for impossible negative trip distances
        (f.col("trip_distance_miles") < 0) |
        # check for negative passenger counts
        (f.col("passenger_count") < 0) |
        # check if pickup is not the expected year or month
        (f.year("pickup_datetime") != year) |
        (f.month("pickup_datetime") != month),
        True
    ).otherwise(False)

    # separate valid and invalid records
    valid_df = validated_df.filter(~invalid_records)
    invalid_df = validated_df.filter(invalid_records)

    # generate validation report
    validation_report_json = {
        "year": year,
        "month": month,
        "valid_records": valid_df.count(),
        "invalid_records": invalid_df.count()
    }

    return valid_df, invalid_df, validation_report_json

def derived_columns(df):
    final_df = df
    final_df = final_df\
        .withColumn("pickup_month", f.date_format("pickup_datetime", "MMMM"))\
        .withColumn("pickup_day", f.date_format("pickup_datetime", "EEEE"))\
        .withColumn("pickup_hour", f.hour("pickup_datetime"))
        
    # create new columns for trip dutation in minutes and trip average speed
    final_df = final_df.withColumn("trip_duration_minutes",
                                                 f.round(f.timestamp_diff("SECOND", f.col("pickup_datetime") , f.col("dropoff_datetime"))/60,2))
    
    #average speed in mph
    final_df = final_df.withColumn("trip_duration_hours",f.timestamp_diff("SECOND", f.col("pickup_datetime") , f.col("dropoff_datetime"))/3600)  
    final_df = final_df.withColumn("average_speed_mph",  
                                                 f.round(f.try_divide(f.col("trip_distance_miles"), f.col("trip_duration_hours")),2))
    
    final_df =  final_df.drop("trip_duration_hours")
    
    # tip_percentage
    final_df =  final_df.withColumn("tip_percentage", 
                                                 f.round(f.try_divide(f.col("tip_amount"), f.col("total_amount")) * 100, 2).cast("string"))
    return final_df

bucket = "nyc-yellow-taxi-trip-records-2026"

# save cleaned, validated, and transformed records
def load_valid(df,validation_report):
    # extract year and month
    year = validation_report["year"]
    month = validation_report["month"]

    # save cleaned records to S3
    df.write.mode("errorifexists").parquet(
        f"s3a://{bucket}/silver/yellow-taxi/year={year}/month={month:02d}/"
    )

# consists of records with broken/impossible data
def load_invalid(df,validation_report):
   # extract year and month
    year = validation_report["year"]
    month = validation_report["month"]

    # save invalid records to S3
    df.write.mode("errorifexists").parquet(
        f"s3a://{bucket}/invalid-records/year={year}/month={month:02d}/"
    )
    
# save data quality stats
def load_validation(validation_report):
    # extract year and month
    year = validation_report["year"]
    month = validation_report["month"]
    # connect to S3
    s3 = boto3.client("s3")
    # save validation report as JSON
    s3.put_object(
        Bucket=bucket,
        Key=f"quality-reports/validation_report_{year}-{month:02d}.json",
        Body=json.dumps(validation_report, indent=4),
        ContentType="application/json"
    )

def main():
    spark = initialize_spark()
    year = "2026"
    month = "01"
    
    # extract local file and upload to s3 bronze
    #load_to_bronze(year, month)

    # extract Bronze data and taxi lookup zones dataset
    df, taxi_zone_df = extract(spark, month)

    # cleaned and joined dfs to be processed into silver layer
    transformed_df = transform(df,taxi_zone_df)
    
    #generate valid and invalid dataframes and the validation report
    valid_df, invalid_df, validation_report_json = validate_taxi_records(transformed_df, year, month)
    
    #create new derived columns with validated df to load to silver
    silver_records = derived_columns(valid_df)
        
    # silver layer. valid upload
    load_valid(silver_records, validation_report_json)
    
    # load invalid dfs to s3 location 
    load_invalid(invalid_df, validation_report_json)
    
    # load validation reports into s3
    load_validation(validation_report_json)
    
    spark.stop()


if __name__ == "__main__":
    main()
