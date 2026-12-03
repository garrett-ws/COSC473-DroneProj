from codrone_edu.drone import *
import time
from datetime import datetime
import csv
import boto3
import os
from dotenv import load_dotenv
from kafka import KafkaProducer
import json
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, window
from pyspark.sql.types import StructType, StructField, DoubleType
import pandas as pd
import glob
import matplotlib.pyplot as plt
from pathlib import Path

load_dotenv()

# Use the current time to create a timestamp to uniquely identify each drone flight
now = datetime.now()
timestamp = now.strftime("%Y-%m-%d_%H%M%S") # Format the date to remove colons to avoid issues in the filename

batch_id = f'batch_{timestamp}' # Store each run in its own sub-folder
file_save_path = f'spark_output/{batch_id}/drone_data' # Graphs and CSVs we create and upload to AWS
# Create the folder now so that the graphs don't error
os.makedirs(file_save_path, exist_ok=True)

##############################
#       Kafka Producer       #
##############################

def kafkaStream():

    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v:json.dumps(v).encode('utf-8')
    )

    fields = ["timestamp", "height", "roll", "pitch", "yaw", "battery"]

    with open(f"{file_save_path}/full_data.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()

        # 1-minute flight at 2 Hz (~120 readings)
        for i in range(120):
            data = {
                "timestamp": time.time(),
                "height": drone.get_height(),
                "roll": drone.get_angle_x(),
                "pitch": drone.get_angle_y(),
                "yaw": drone.get_angle_z(),
                "battery": drone.get_battery()
            }
            producer.send("drone_telemetry", data)
            writer.writerow(data)
            time.sleep(0.5)

    # Flush any remaining windows after the 60 seconds are up so that data isn't truncated
    flush_time = time.time() + 25
    flush_data = {
        "timestamp": flush_time,
        "height": None,
        "roll": None,
        "pitch": None,
        "yaw": None,
        "battery": None
    }
    producer.send("drone_telemetry", flush_data)
    producer.flush()
    producer.close()

drone = Drone()
drone.connect()

##############################
# Spark Structured Streaming #
##############################

spark = ( SparkSession.builder
         .appName("DroneTelemetry")
         .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
         .getOrCreate() 
         )

schema = StructType([
    StructField("timestamp", DoubleType()),
    StructField("height", DoubleType()),
    StructField("roll", DoubleType()),
    StructField("pitch", DoubleType()),
    StructField("yaw", DoubleType()),
    StructField("battery", DoubleType())
])

raw_df = (spark.readStream
          .format("kafka")
          .option("kafka.bootstrap.servers", "localhost:9092")
          .option("subscribe", "drone_telemetry")
          .load())

telemetry_df = raw_df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

agg_df = (telemetry_df
          .withColumn("timestamp", col("timestamp").cast("timestamp"))
          .withWatermark("timestamp", "10 seconds")
          .groupBy(window(col("timestamp"), "10 seconds"))
          .agg(              
              avg("height").alias("avg_height"),
              avg("roll").alias("avg_roll"),
              avg("pitch").alias("avg_pitch"),
              avg("yaw").alias("avg_yaw"),
              avg("battery").alias("avg_battery")
          )
          .select(col("window.start").alias("start_time"),
                  col("window.end").alias("end_time"),
                  "avg_height",
                  "avg_roll",
                  "avg_pitch",
                  "avg_yaw",
                  "avg_battery")
)

agg_df = agg_df.withColumn("partition_time", col("start_time")) # Add a partition_time col

query = (agg_df.writeStream
         .outputMode("append")
         .format("csv")
         .option("header", "true")
         .partitionBy("partition_time")
         .option("path", f"spark_output/{batch_id}")
         .option("checkpointLocation", f"checkpoint_dir/{batch_id}")         
         .start())

# Start the Kafka stream
producer_thread = threading.Thread(target=kafkaStream, daemon=True)
producer_thread.start()
producer_thread.join()

# Ensure the query finished writing the data before stopping it
empty_checks = 0
while query.isActive:
    progress = query.lastProgress
    status = query.status

    # If the query does not have any more data to write then end the query after checking twice
    if progress and not status["isDataAvailable"] and progress["numInputRows"] == 0:
        empty_checks += 1

        if empty_checks >= 2:
            query.stop()
            break
    else:
        empty_checks = 0
        
    time.sleep(2)

##############################
#     Data Visualization     #
##############################

# Read all CSV files generated by Spark
files = glob.glob(f"spark_output/{batch_id}/partition_time*/**/*.csv", recursive=True)
df = pd.concat([pd.read_csv(f) for f in files]).sort_values("start_time")

# Convert timestamps to datetime
df['start_time'] = pd.to_datetime(df['start_time'])
df['start_time'] = df['start_time'].dt.tz_localize(None)

# Plot average height
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_height'], marker='o')
plt.title("Average Drone Height per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Height (cm)")
plt.grid(True)
plt.savefig(f"{file_save_path}/drone_avg_height.png", dpi=300, bbox_inches="tight")

# Plot average roll
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_roll'], marker='o', color='orange')
plt.title("Average Drone Roll per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Roll (Deg)")
plt.grid(True)
plt.savefig(f"{file_save_path}/drone_avg_roll.png", dpi=300, bbox_inches="tight")

# Plot average pitch
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_pitch'], marker='o', color='red')
plt.title("Average Drone Pitch per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Pitch (Deg)")
plt.grid(True)
plt.savefig(f"{file_save_path}/drone_avg_pitch.png", dpi=300, bbox_inches="tight")

# Plot average yaw
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_yaw'], marker='o', color='yellow')
plt.title("Average Drone Yaw per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Yaw (Deg)")
plt.grid(True)
plt.savefig(f"{file_save_path}/drone_avg_yaw.png", dpi=300, bbox_inches="tight")

# Plot average battery
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_battery'], marker='o', color='green')
plt.title("Average Drone Battery per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Battery (%)")
plt.grid(True)
plt.savefig(f"{file_save_path}/drone_avg_battery.png", dpi=300, bbox_inches="tight")

##############################
#      AWS Data Upload       #
##############################

# Write the concatanated csv files to a single csv
df.to_csv(f'{file_save_path}/drone_avg_data_{timestamp}.csv', index=False)

# Create list of files to upload (only the .csv and .png files)
script_dir = Path(__file__).resolve().parent
aws_upload_folder = script_dir/file_save_path

files_to_upload = [
    f for f in aws_upload_folder.iterdir()
    if f.is_file()
]

# Upload the csv files and graphs to AWS
s3_client = boto3.client('s3')

for file in files_to_upload:
    filename = file.name
    awspath = f'drone_avg_data_{timestamp}/{filename}'
    s3_client.upload_file(file, os.environ["AWS_BUCKET"], awspath)
    print(f"Uploaded {filename}")

drone.disconnect()