from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession, DataFrame
import sys
import os

python_path = sys.executable
os.environ['PYSPARK_PYTHON'] = python_path

os.environ['JAVA_HOME'] = r'C:\Users\hp\.jdks\corretto-1.8.0_432'

conf = SparkConf().setAppName("pyspark").setMaster("local[*]").set("spark.driver.host","localhost").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)

spark = SparkSession.builder.getOrCreate()

spark.read.format("csv").load("data/test.txt").toDF("Success").show(20, False)


##################🔴🔴🔴🔴🔴🔴 -> DONT TOUCH ABOVE CODE -- TYPE BELOW ##########
data=[
    ("Dept 3",500),
    ("Dept 3",200),
    ("Dept 1",1000),
    ("Dept 1",700),
    ("Dept 1",500),
    ("Dept 2",400),
    ("Dept 2",200),

]
column=["Dept","Salary"]
df = spark.createDataFrame(data).toDF("data","column")

from  pyspark.sql.window import Window
##########################


from pyspark.sql.functions import *

windf=Window.partitionBy("Dept").orderBy(col("Salary").desc())
dfrank=df.withColumn("drank", dense_rank() .over(windf))
dfrank.show()
finaldf=dfrank.filter("drank=2").drop("drank")
finaldf.show()

"""
df = spark.read.format("csv").option("mode","failfast").option("header","true").load("usdata.csv")
df.show()



df.write.format("parquet").mode("overwrite").save("parquetdata")
"""