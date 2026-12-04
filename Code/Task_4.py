import sys, string
import os
import socket
import time
import operator
import boto3
import json
from pyspark.sql import Row, SparkSession
from pyspark.sql.streaming import DataStreamWriter, DataStreamReader
from pyspark.sql.functions import explode, split, window, col, count
from pyspark.sql.types import IntegerType, DateType, StringType, StructType
from pyspark.sql.functions import sum, avg, max, when
from datetime import datetime

if __name__ == "__main__":
    spark = SparkSession \
        .builder \
        .appName("NasaLogSparkStreaming") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    # Question 1 (2 points) TODO: load data by specifying the host value and port value
    #This was taken from the lab and then altered
    logsDF = spark.readStream.format("socket").option("host", "stream-emulator.data-science-tools.svc.cluster.local")\
             .option("port", 5551).option('includeTimestamp', 'true').load()

    logsDF = logsDF.select(explode(split(logsDF.value, " ")).alias("logs"), logsDF.timestamp)

    #First query created using append
    query = logsDF.writeStream.outputMode("append")\
                .option("truncate", "false")\
                .format("console")\
                .start()

    
    # Question 2 (2 points) TODO: define a watermark on the timestamp column with a delay of 3 seconds.
    #using .withWatermark to define this
    logsDF = logsDF.withWatermark("timestamp", "3 seconds")

    
    logsDF = logsDF.withColumn('idx', split(logsDF['logs'], ',').getItem(0)) \
        .withColumn('hostname', split(logsDF['logs'], ',').getItem(1)) \
        .withColumn('time', split(logsDF['logs'], ',').getItem(2)) \
        .withColumn('method', split(logsDF['logs'], ',').getItem(3)) \
        .withColumn('url', split(logsDF['logs'], ',').getItem(4)) \
        .withColumn('responsecode', split(logsDF['logs'], ',').getItem(5)) \
        .withColumn('bytes', split(logsDF['logs'], ',').getItem(6))

    # For other quesions, please start from this line.
    # Question 3: Define a query to display the dataset in the console using append mode
    
    query = logsDF.writeStream.outputMode("append").option("truncate", "false").format("console")\
                    .start()

    # Question 4: Create a query that counts the number of lines in the "URL", that contains a gif in each time window
    #At first use .filter to find out which rows have 'gif' in the url column
    linesno_DF = logsDF.filter(logsDF.url.contains("gif"))

    #Then create the slidingWindow using the groupBy and window() methods, then calculate the gif count using .agg and count()
    linesno_DF = linesno_DF.groupBy(window("timestamp", "60 seconds", "30 seconds"))
    gifDF = linesno_DF.agg(count(col("url")).alias("gif_count"))

    #Create a query changing the output mode to update 
    query = gifDF.writeStream.outputMode("update").option("truncate", "false").format("console")\
                .start()
    

    # Question 5: This will group the dataset by hostname, aggregating the bytes as total_bytes sorting total_bytes in descending order
    #Similar logic as before using .groupBy, with the window() method., grouping the dataset by hostname
    host_groupDF = logsDF.groupBy(window("timestamp", "60 seconds", "30 seconds"), "hostname")

    #The total bytes are aggregated using .agg and .sum and orderBy() is sort the totalbytes
    host_groupDF = host_groupDF.agg(sum(col("bytes")).alias("total_bytes"))
    hostnameDF = host_groupDF.orderBy(host_groupDF.total_bytes, ascending = False)

    #This creates a query with the complete outputmode
    query = hostnameDF.writeStream.outputMode("complete").option("truncate", "false").format("console")\
                      .start()
    
    # Question 6:
    #Similar to the past two tasks though focus on using trigger rather than window
    
    # use filter to extract the data and .groupBy(), .agg() and count() to find the total correct count
    getDF = logsDF.filter(((logsDF.method) == 'GET') & ((logsDF.responsecode) == '200'))
    methodDF = getDF.groupBy("hostname").agg(count(col("method")).alias("correct_count"))

    #This creates a query with the complete outputmode and .trigger
    query = methodDF.writeStream.outputMode("complete").option("truncate", "false").format("console").trigger(processingTime='10 seconds')\
                      .start()
    
    
    time.sleep(100)

    query.stop()

    spark.stop()
