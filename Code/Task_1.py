import sys, string
import os
import socket
from pyspark.sql import SparkSession
from datetime import datetime
from pyspark.sql.functions import from_unixtime, date_format, col, to_date, concat_ws, sum, month, to_timestamp, count
from pyspark.sql.types import FloatType, IntegerType


if __name__ == "__main__":

    spark = SparkSession\
        .builder\
        .appName("task1")\
        .getOrCreate()

    def good_yellow_line(line):
        try:
            fields = line.split(',')
            if len(fields)!=17:
                return False
            return True
        except:
            return False
    
    s3_data_repository_bucket = os.environ['DATA_REPOSITORY_BUCKET']
    s3_endpoint_url = os.environ['S3_ENDPOINT_URL']+':'+os.environ['BUCKET_PORT']
    s3_access_key_id = os.environ['AWS_ACCESS_KEY_ID']
    s3_secret_access_key = os.environ['AWS_SECRET_ACCESS_KEY']
    s3_bucket = os.environ['BUCKET_NAME']

    hadoopConf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoopConf.set("fs.s3a.endpoint", s3_endpoint_url)
    hadoopConf.set("fs.s3a.access.key", s3_access_key_id)
    hadoopConf.set("fs.s3a.secret.key", s3_secret_access_key)
    hadoopConf.set("fs.s3a.path.style.access", "true")
    hadoopConf.set("fs.s3a.connection.ssl.enabled", "false")

    #Task 1.1:
    yellowdf = spark.read.options(header='True', inferSchema='True').csv("s3a://"+ s3_data_repository_bucket + "/ECS765/nyc_taxi/yellow_tripdata/2023/")
    taxidf = spark.read.options(header='True', inferSchema='True').csv("s3a://"+ s3_data_repository_bucket + "/ECS765/nyc_taxi/taxi_zone_lookup.csv")

    total_number_entries = yellowdf.count()
    print("Entries :", total_number_entries)

    #Task 1.2:
    #all of the filter functions, filtering for each condition (fare_amount, trip_distance and the different dates)
    yellow_filtered = yellowdf.filter((col("fare_amount") > 50) & (col("trip_distance") < 1) & (to_date(col("tpep_pickup_datetime")) >= "2023-02-01") & (to_date(col("tpep_pickup_datetime")) <= "2023-02-07"))

    #converts the tpep_pickup_datetime to YYYYMMDD, using pyspark-specific language
    yellow_filtered_df = yellow_filtered.withColumn("trip_date", date_format(col("tpep_pickup_datetime"), "yyyy-MM-dd"))
    yellow_filtered_df = yellow_filtered_df.groupBy("trip_date") #This will then group the column by trip_date
    yellow_filtered_df = yellow_filtered_df.count()#This will then count the columns
    yellow_filtered_df = yellow_filtered_df.withColumnRenamed("count", "trip_count")

    #This sorts the dates to make them in ascending order, in this case it would be 2023-02-01 to 2023-02-07
    yellow_filtered_df = yellow_filtered_df.sort("trip_date")
    yellow_filtered_df.show()


    #Task 1.3:
    #Step 1, joining the two datasets with a left join and renaming borough, zone and service_zone.
    yellowtaxi_pickupdf = yellowdf.join(taxidf, yellowdf.PULocationID == taxidf.LocationID,"left")
    yellowtaxi_pickupdf = yellowtaxi_pickupdf.withColumnRenamed("Borough", "Pickup_Borough")
    yellowtaxi_pickupdf = yellowtaxi_pickupdf.withColumnRenamed("Zone", "Pickup_Zone")
    yellowtaxi_pickupdf = yellowtaxi_pickupdf.withColumnRenamed("service_zone", "Pickup_service_zone")

    #Step 2, dropping the LocationID and the PULocation as required
    yellowtaxi_pickupdf = yellowtaxi_pickupdf.drop("LocationID", "PULocationID")

    #Step 3, a similar process to the first stage, changing the name to dropoff as it will mix it up this happened to me and it ended up messing up the final schema (write this in the report)
    yellowtaxi_dropdf = yellowtaxi_pickupdf.join(taxidf, yellowdf.DOLocationID == taxidf.LocationID,"left")
    yellowtaxi_dropdf = yellowtaxi_dropdf.withColumnRenamed("Borough", "Dropoff_Borough")
    yellowtaxi_dropdf = yellowtaxi_dropdf.withColumnRenamed("Zone", "Dropoff_Zone")
    yellowtaxi_dropdf = yellowtaxi_dropdf.withColumnRenamed("service_zone", "Dropoff_service_zone")

    #Step 4, dropping the LocationID and the DOLocationID and using printSchema() which then will give you the final schema
    yellowtaxidf = yellowtaxi_dropdf.drop("LocationID", "DOLocationID")
    yellowtaxidf.printSchema()

    
    #Task 1.4
    #Use .withColumn to make the route and month column
    #Use the concat_ws to create the route column, and the month() method to create the month column.
    yellowtaxidf = yellowtaxidf.withColumn("route", concat_ws(" to ", yellowtaxidf.Pickup_Borough, yellowtaxidf.Dropoff_Borough))
    yellowtaxidf = yellowtaxidf.withColumn("Month", month(yellowtaxidf.tpep_pickup_datetime))
    
    yellowtaxidf.show(10, False)

    #Task 1.5
    #Use .groupBy(), .agg() and sum for both, with .withColumn to then create the average tip column
    monthroute_df = yellowtaxidf.groupBy("Month", "route").agg((sum("tip_amount").alias("total_tip_amount")), (sum("passenger_count").alias("total_passenger_count")))
    monthroute_df = monthroute_df.withColumn("average_tip_per_passenger", (monthroute_df.total_tip_amount)/(monthroute_df.total_passenger_count))
    
    monthroute_df.show(10, False)

    #Task 1.6: Find the entries where "average_tip_per_passenger" is equal to 0
    #Use the .filter method, while using a boolean operator to check if the tip per passenger is equal to 0 
    
    zero_average_tipdf = monthroute_df.filter(monthroute_df.average_tip_per_passenger == 0)
    zero_average_tipdf.show(20, truncate=False)

    #Task 1.7: Find the top 10 routes in terms of the average_tip_per_passenger. 
    #Use the .orderBy function and set ascending to false to reverse the index
    
    toptip_df = monthroute_df.orderBy(monthroute_df.average_tip_per_passenger, ascending=False)
    toptip_df.show(10, truncate = False)
    
    
    spark.stop()
