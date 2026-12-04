import sys, string
import os
import socket
import time
import operator
import boto3
import json
from pyspark.sql import SparkSession
from datetime import datetime

from functools import reduce
from pyspark.sql.functions import col, lit, when, concat_ws
from pyspark import *
from pyspark.sql import *
from pyspark.sql.types import *
import graphframes
from graphframes import *


if __name__ == "__main__":

    spark = SparkSession\
        .builder\
        .config("spark.jars.packages", "graphframes:graphframes:0.8.2-spark3.2-s_2.12")\
        .appName("graphframes")\
        .getOrCreate()

    sqlContext = SQLContext(spark)
    # shared read-only object bucket containing datasets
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

    #Task 3.1 - Load each monthly CSV files from the Green Taxi dataset, which should be printed into a single DF printing the values
    #Loaded using .read.options same as the other two tasks
    greendf = spark.read.options(header='True', inferSchema='True').csv("s3a://"+ s3_data_repository_bucket + "/ECS765/nyc_taxi/green_tripdata/2023/")
    taxidf = spark.read.options(header='True', inferSchema='True').csv("s3a://"+ s3_data_repository_bucket + "/ECS765/nyc_taxi/taxi_zone_lookup.csv")

    #count to get the total count to be printed 
    total_green_count = greendf.count()
    print("The total amount of entries: ", total_green_count)
    #greendf.printSchema()
    #taxidf.printSchema()

    #Task 3.2 - Define StructType for vertexSchema and edgeSchema, constructing the edges dataframe and vertices dataframe
    #Applying the same logic that was shown in lab5 

    #StructType is defined for both the vertex and the edge
    vertexSchema = StructType([
        StructField("id", IntegerType(), False),
        StructField("Borough", StringType(), False),
        StructField("Zone", StringType(), False),
        StructField("service_zone", StringType(), False)])

    edgeSchema = StructType([
        StructField("src", IntegerType(), False),
        StructField("dst", IntegerType(), False)
    ])

   #taxivertexdf uses .schema 
    greenedgedf = spark.read.options(header='True', inferSchema='True').csv("s3a://"+ s3_data_repository_bucket + "/ECS765/nyc_taxi/green_tripdata/2023/")
    taxivertexdf = spark.read.options(header='True', inferSchema='True').schema(vertexSchema).csv("s3a://"+ s3_data_repository_bucket + "/ECS765/nyc_taxi/taxi_zone_lookup.csv") 

    green_edge = greenedgedf.select(greenedgedf.PULocationID.alias("src"), greenedgedf.DOLocationID.alias("dst"))

    #both DataFrames are shown, displaying 5 and not truncating the fields
    green_edge.show(5, False)
    taxivertexdf.show(5, False)


    #Task 3.3 - Create a graph using vertices and edges 
    #Graphframe function is called with DFs as parameters
    greentaxi_graph = GraphFrame(taxivertexdf, green_edge)

    #the same logic applied in the lab '.triplets.show' applied in this context
    greentaxi_graph.triplets.show(10, False)

    

    #Task 3.4 - Count connected vertices (the src to dst) with the same Borough and service_zone.
    greentaxi = greentaxi_graph.triplets

    #filter is used to ensure that the values match from src to dst and create columns required
    filtered = greentaxi.filter((col("src.Borough") == col("dst.Borough")) & (col("src.service_zone") == col("dst.service_zone"))) \
    .select(col("src.id").alias("id_src"), col("dst.id").alias("id_dst"), col("dst.Borough").alias("Borough"), col("dst.service_zone").alias("Service_zone"))

    #this will give the total vertices
    count = filtered.count()
    
    filtered.show(10, False)
    print("The total amount is: ", count)


   #Task 3.5 - Find the shortest path from all of the vertices within the graph, to vertex 1, to specify 
   #This is done using the shortestPaths method with the vertexid 1 as the landmark
    shortest_results = greentaxi_graph.shortestPaths(landmarks=["1"])

    #Two columns created using .withColumn(), using concat_ws
    shortest_distance = shortest_results.withColumn("shortest_distance", shortest_results.distances["1"])
    shortest_distance = shortest_distance.withColumn("id_to_1", concat_ws("->", shortest_results.id, lit(1)))

    #.select is used to create the required table
    shortest_distance = shortest_distance.select(shortest_distance.id_to_1, shortest_distance.shortest_distance)
    shortest_distance.show(10, False)
    

    #Task 3.6: - This task is to perform a page rank on the graph dataframe, where we use both resetprobability and tol.

    #Use the created graphframe to conduct a page rank
    #Using the PageRank function in pyspark, where I set the resetProbability and tolerance to the ones given in the instruction manual
    sorted_pagerank = greentaxi_graph.pageRank(resetProbability=0.17, tol=0.01).vertices.sort("pagerank", ascending = False)

    #table created using .select to select the columns
    pagerank = sorted_pagerank.select("id", "pagerank")
    
    pagerank.show(5,False)
    
    


