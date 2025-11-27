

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


##################🔴🔴🔴🔴🔴🔴 -> DONT TOUCH ABOVE CODE -- TYPE BELOW ####################################

##########Scenrio 1############
"""
data = [
    ('A', 'D', 'D'),
    ('B', 'A', 'A'),
    ('A', 'D', 'A')
]

df = spark.createDataFrame(data).toDF("TeamA", "TeamB", "Won")
df.show()
from pyspark.sql.functions import *
df1=df.select(col("TeamA").alias("TeamName"),col("Won"))
df2=df.select(col("TeamB").alias("TeamName"),col("Won"))

unidf=df1.union(df2)
unidf.show()

windf=unidf.withColumn("woncnt",expr(
                                              case when TeamName == Won then 1
                                               else 0 end ))

windf.show()


grpdf=windf.groupBy("TeamName").agg(sum("woncnt").alias("Won")).orderBy("TeamName")
grpdf.show()

"""
##########Scenrio 2############
"""
data1 = [
    (1, "Henry"),
    (2, "Smith"),
    (3, "Hall")
]
columns1 = ["id", "name"]
rdd1 = sc.parallelize(data1,1)
df1 = rdd1.toDF(columns1)
df1.show()
data2 = [
    (1, 100),
    (2, 500),
    (4, 1000)
]
columns2 = ["id", "salary"]
rdd2 = sc.parallelize(data2,1)
df2 = rdd2.toDF(columns2)

df2.show()

unidf=df1.join(df2,["id"],"left").orderBy("id")
unidf.show()

from pyspark.sql.functions import *

saldf=unidf.withColumn("salary" ,expr('case when salary is null then 0 else salary end'))
saldf.show()

"""


#########Scenrio_3###########
"""

from pyspark.sql.functions import *

data = [
    (101, "Eng", 90),
    (101, "Sci", 80),
    (101, "Mat", 95),
    (102, "Eng", 75),
    (102, "Sci", 85),
    (102, "Mat", 90)
]
columns = ["Id", "Subject", "Marks"]
rdd = spark.sparkContext.parallelize(data)
df = rdd.toDF(columns)
df.show()
prefinaldf=(df.groupBy("id")
         .pivot("Subject")
         .agg(first("Marks")))

prefinaldf.show()


finaldf=prefinaldf.select("id","Eng","Sci","Mat").show()
"""

########Scenrio-13/12/24############



###data = [
    ("SEA", "SF", 300),
    ("CHI", "SEA", 2000),
    ("SF", "SEA", 300),
    ("SEA", "CHI", 2000),
    ("SEA", "LND", 500),
    ("LND", "SEA", 500),
    ("LND", "CHI", 1000),
    ("CHI", "NDL", 180)]
header=["from_","to","dist"]
header1=["from1","to1","dist1"]

df=spark.createDataFrame(data,header)
df1=spark.createDataFrame(data,header1)

df.show()

from pyspark.sql.functions import *

joindf=(
         df.join(df1, (df["from_"] == df1["to1"]) & (df["to"] == df1["from1"]),"inner")
        .groupBy(df["from_"],df["to"])
        .agg(sum(df["dist"]+df1["dist1"]).alias("ROUNDTRIP"))
        .filter("from_ < to")
)
joindf.show()
###











