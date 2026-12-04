import sys, string
import os
import math
import socket
from pyspark.sql import SparkSession
from datetime import datetime

from pyspark.sql.functions import from_unixtime, date_format, col, to_date, concat_ws, sum, month, to_timestamp, count, \
    year, countDistinct, expr, round, unix_timestamp, udf
from pyspark.sql.types import FloatType, IntegerType, DoubleType

if __name__ == "__main__":
    spark = SparkSession \
        .builder \
        .appName("task2") \
        .getOrCreate()
    s3_data_repository_bucket = os.environ['DATA_REPOSITORY_BUCKET']
    s3_endpoint_url = os.environ['S3_ENDPOINT_URL'] + ':' + os.environ['BUCKET_PORT']
    s3_access_key_id = os.environ['AWS_ACCESS_KEY_ID']
    s3_secret_access_key = os.environ['AWS_SECRET_ACCESS_KEY']
    s3_bucket = os.environ['BUCKET_NAME']

    hadoopConf = spark.sparkContext._jsc.hadoopConfiguration()
    hadoopConf.set("fs.s3a.endpoint", s3_endpoint_url)
    hadoopConf.set("fs.s3a.access.key", s3_access_key_id)
    hadoopConf.set("fs.s3a.secret.key", s3_secret_access_key)
    hadoopConf.set("fs.s3a.path.style.access", "true")
    hadoopConf.set("fs.s3a.connection.ssl.enabled", "false")

    #Task 2.1:
    #This is similar to task1 in the sense that I need to use the CSV method to transform it into a dataframe 
    blocksdf = spark.read.options(header='True', inferSchema='True').csv("s3a://"+ s3_data_repository_bucket + "/ECS765/ethereum/blocks.csv")
    transactiondf = spark.read.options(header='True', inferSchema='True').csv("s3a://"+ s3_data_repository_bucket + "/ECS765/ethereum/transactions.csv")

    #This prints out both schemas
    blocksdf.printSchema()
    transactiondf.printSchema()

    #Task 2.2: Evaluate the top 10 miners
    #data grouped by the 'miner' column, to find total block size .agg and sum are used 
    top10mine_df = blocksdf.groupBy("miner").agg((sum(blocksdf.size).alias("total_size")))

    #This will sort it in ascending order ready to be shown
    top10mine_df = top10mine_df.orderBy(top10mine_df.total_size, ascending=False)
    top10mine_df.show(10, False)


    #Task 2.3:
    #This conerts the UNIX timestamp into a formatted readable timestamp, using the from_unixtime method that is called above
    blocksdf_date = blocksdf.withColumn("formatted_data", from_unixtime(blocksdf.timestamp, "yyyy-MM-dd"))

    #DataFrame created from the timestamp and formatted_data column.
    blocksdf_date = blocksdf_date.select(blocksdf_date.timestamp, blocksdf_date.formatted_data)
    blocksdf_date.show(10, False)
    
    #Task 2.4: join the two hash columns from the two tables

    #.join is used and it inner is stated at the end, .count() counts all merged lines to thne be printed
    merged_df = transactiondf.join(blocksdf, transactiondf.block_hash == blocksdf.hash, "inner")
    no_of_linesmerged = merged_df.count()

    print("Number of lines in the merged dataset: ", no_of_linesmerged)

    #Task 2.5: September 2015
    #converts timestamp to datetime format similar to 2.3
    merged_df = merged_df.withColumn("formatted_date", from_unixtime(merged_df.timestamp, "yyyy-MM-dd"))

    #filter for all dates in september
    sept_df = merged_df.filter((col("formatted_date") >= "2015-09-01") & (col("formatted_date") <= "2015-09-30"))

    #group by the date where block counts and unique addresses are found
    sept_df = sept_df.groupBy("formatted_date")\
    .agg(
        count("block_hash").alias("block_count"),
        countDistinct("from_address").alias("unique_senders_count_number"))\
    .orderBy("formatted_date")

    sept_df.show(10, False)

    #sends data to bucket as csv for graph plot
    sept_df.coalesce(1).write.save("s3a://" + s3_bucket + "/task2/5", "csv", "overwrite", header=True)
    

    #Task 2.6:
    #filter to extract october dates
    opt_df = merged_df.filter(((merged_df.formatted_date) >= "2015-10-01") & ((merged_df.formatted_date) <= "2015-10-31") & (col("transaction_index") == 0))

    #column for total_transaction fee created, must be cast as double
    opt_df = opt_df.withColumn("total_transaction_fee", (opt_df.gas * opt_df.gas_price).cast("double")) 

    #grouped and ordered by data
    opt_df = opt_df.groupBy("formatted_date").agg(sum("total_transaction_fee").alias("total_transaction_fee"))\
                .orderBy("formatted_date")
    
    opt_df.show(10, False)

    #data sent to bucket as csv for graph plot
    opt_df.coalesce(1).write.save("s3a://" + s3_bucket + "/task2/Q6_values", "csv", "overwrite", header=True)

    #now = datetime.now()
    #date_time = now.strftime("%d-%m-%Y_%H:%M:%S")
    #rideshare_tripZone_df.coalesce(1).write.csv("s3a://" + s3_bucket + "/merged_data_" + date_time + ".csv", header=True)
    #rideshare_tripZone_df.write.csv("s3a://" + s3_bucket + "/processed_data_" + date_time, header=True)

    spark.stop()
