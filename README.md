# COSC473-DroneProj
## Requirements
Run `pip install -r requirements.txt` to install the necessary packages in your environment.

## Kafka Setup

Install Docker for your respective OS. [Official Site](https://docs.docker.com/engine/install/)

After installing Docker install the official Apache Kafka JVM Docker image by running `docker pull apache/kafka:4.4.0` from a terminal.

Start the Kafka Server before running the program: `docker run -p 9092:9092 apache/kafka:4.4.0`

## .env File

The .env file has 4 variables that must be setup.

`AWS_BUCKET=YOUR-BUCKET-NAME`

`AWS_ACCESS_KEY_ID`

`AWS_SECRET_ACCESS_KEY`

`AWS_SESSION_TOKEN`

When using AWS Learner Lab the `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` can be found by clicking `AWS Details` > then under `AWS CLI` click `Show`. 

> [!IMPORTANT]
> Whenever you relaunch an AWS Learner Lab instance, even when using the same bucket these AWS keys and token values will change.


## Output

This program will collect data from a CoDrone EDU drone will it is flying. The data is sent to a Kafka Producer, which then sends the data to a Spark Structured Streaming Window. The average values for each Window are written to disk in a .csv file. The values in the .csv files are read into a pandas dataframe and the average values for various drone sensor values plotted using matplotlib. The plotted graphs are saved to disk. 

At the same time that Kafka is sending data to Spark, it is also writes all data collected to a .csv file to collect the data on the entire run.

The graphs, a concatenated .csv of of the averages (from the Spark Windows), and a .csv showing all data points collected are uploaded into an S3 bucket.

![Graphs of drone sensor data averages](assets/drone_data_combined.jpg)
