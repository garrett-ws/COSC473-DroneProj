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

load_dotenv()

now = datetime.now()
timestamp = now.strftime("%Y-%m-%d_%H%M%S") # Format the date to remove colons to avoid issues in the filename

batch_id = f'batch_{timestamp}' # Store each run in its own sub-folder

##############################
#       Kafka Producer       #
##############################

def kafkaStream():

    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v:json.dumps(v).encode('utf-8')
    )

    fields = ["timestamp", "height", "roll", "pitch", "yaw", "battery"]

    with open(f"spark_output/{batch_id}/full_data.csv", "w", newline="") as f:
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
    producer.close
#FIXME temp remove to debug 
"""
    # Push any remaining windows after the 60 seconds are up
    flush_time = time.time() + 25
    flush_data = {
        "timestamp": flush_time,
        "height": drone.get_height(),
        "roll": drone.get_angle_x(),
        "pitch": drone.get_angle_y(),
        "yaw": drone.get_angle_z(),
        "battery": drone.get_battery()
    }
    producer.send("drone_telemetry", flush_data)

    # Flush and close the producer
    producer.flush()"""
# producer.close()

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

# FIXME debug df/query to see if all 120 readings are being captured or if a flush is needed
debug_df = (telemetry_df
          .withColumn("timestamp", col("timestamp").cast("timestamp"))
          .withColumn("win", window(col("timestamp"), "10 seconds"))
          .select(col("win.start").alias("start_time"),
                  col("win.end").alias("end_time"),
                  "height",
                  "roll",
                  "pitch",
                  "yaw",
                  "battery")
)

debug_df = debug_df.withColumn("partition_time", col("start_time")) # Add a partition_time col

debug_query = (debug_df.writeStream
         .outputMode("append")
         .format("csv")
         .option("header", "true")
         .partitionBy("partition_time")
         .option("path", f"spark_output/{batch_id}/debug")
         .option("checkpointLocation", f"checkpoint_dir/{batch_id}/debug")
         .start())

# Start the Kafka stream
producer_thread = threading.Thread(target=kafkaStream, daemon=True)
producer_thread.start()

time.sleep(75) # Give some extra time so that the query doesn't stop early
query.stop()

##############################
#     Data Visualization     #
##############################

# Read all CSV files generated by Spark
files = glob.glob(f"spark_output/{batch_id}/partition_time*/**/*.csv", recursive=True)
df = pd.concat([pd.read_csv(f) for f in files]).sort_values("start_time")

# Convert timestamps to datetime
df['start_time'] = pd.to_datetime(df['start_time'])
df['start_time'] = df['start_time'].dt.tz_localize(None)


# FIXME write the debug stream/query to a pandas df -> csv to see if all 120 readings are being captured
debug_files = glob.glob(f"spark_output/{batch_id}/debug/partition_time*/**/*.csv", recursive=True)
debug_pd_df = pd.concat([pd.read_csv(f) for f in debug_files]).sort_values("start_time")
debug_pd_df['start_time'] = pd.to_datetime(debug_pd_df['start_time'])
debug_pd_df['start_time'] = debug_pd_df['start_time'].dt.tz_localize(None)
debug_pd_df.to_csv(f"spark_output/{batch_id}/pandas_df.csv", index=False)

# FIXME debug statements, remove when done
print(df.dtypes)
print(df.head(10))
print(df.describe())
print("Columns:", df.columns.tolist())
print("Dtypes:\n", df.dtypes)
print("Sample row:\n", df.iloc[0])

# Plot average height
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_height'], marker='o')
plt.title("Average Drone Height per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Height (cm)")
plt.grid(True)
plt.savefig(f"spark_output/{batch_id}/drone_avg_height.png", dpi=300, bbox_inches="tight")
plt.show()

# Plot average roll
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_roll'], marker='o', color='orange')
plt.title("Average Drone Roll per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Roll (Deg)")
plt.grid(True)
plt.savefig(f"spark_output/{batch_id}/drone_avg_roll.png", dpi=300, bbox_inches="tight")
plt.show()

# Plot average pitch
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_pitch'], marker='o', color='red')
plt.title("Average Drone Pitch per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Pitch (Deg)")
plt.grid(True)
plt.savefig(f"spark_output/{batch_id}/drone_avg_pitch.png", dpi=300, bbox_inches="tight")
plt.show()

# Plot average yaw
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_yaw'], marker='o', color='yellow')
plt.title("Average Drone Yaw per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Yaw (Deg)")
plt.grid(True)
plt.savefig(f"spark_output/{batch_id}/drone_avg_yaw.png", dpi=300, bbox_inches="tight")
plt.show()

# Plot average battery
plt.figure(figsize=(10,5))
plt.plot(df['start_time'], df['avg_battery'], marker='o', color='green')
plt.title("Average Drone Battery per 10-Second Window")
plt.xlabel("Time")
plt.ylabel("Battery (%)")
plt.grid(True)
plt.savefig(f"spark_output/{batch_id}/drone_avg_battery.png", dpi=300, bbox_inches="tight")
plt.show()

drone.disconnect()