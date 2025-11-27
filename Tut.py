from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession, DataFrame
import sys
import os

python_path = sys.executable
os.environ['PYSPARK_PYTHON'] = python_path

os.environ['JAVA_HOME'] = r'C:\Users\hp\.jdks\corretto-1.8.0_432'

os.environ['PYSPARK_SUBMIT_ARGS'] = '--jars file:///E:/kinjar/* pyspark-shell'


conf = SparkConf().setAppName("pyspark").setMaster("local[*]").set("spark.driver.host","localhost").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)

spark = SparkSession.builder.getOrCreate()

spark.read.format("csv").load("data/test.txt").toDF("Success").show(20, False)


##################🔴🔴🔴🔴🔴🔴 -> DONT TOUCH ABOVE CODE -- TYPE BELOW ####################################


from pyspark.sql.functions import *

"""
kinesisdf = (

    spark
    .readStream
    .format("aws-kinesis")
    .option("kinesis.streamName","Basava")
    .option("kinesis.endpointUrl","https://kinesis.ap-south-1.amazonaws.com")
    .option("kinesis.startingposition","TRIM_HORIZON")
    .load()
    .withColumn("data",expr("cast(data as string)"))
    .select("data")

)


kinesisdf.writeStream.format("console").start().awaitTermination()
"""


write=spark.read.format("parquet").option("header","true").load("parquetdata")
write.show()
