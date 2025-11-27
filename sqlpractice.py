from itertools import product
from xml.dom.minidom import ProcessingInstruction

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
import sys
import os

python_path = sys.executable
os.environ['PYSPARK_PYTHON'] = python_path

os.environ['JAVA_HOME'] = r''

conf = SparkConf().setAppName("pyspark").setMaster("local[*]").set("spark.driver.host","localhost").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)

spark = SparkSession.builder.getOrCreate()

spark.read.format("csv").load("data/test.txt").toDF("Success").show(20, False)

print("##########################################################################")



## SQL PREPARATION



print("========= DATA PREPARATION======")

data = [
    (0, "06-26-2011", 300.4, "Exercise", "GymnasticsPro", "cash"),
    (1, "05-26-2011", 200.0, "Exercise Band", "Weightlifting", "credit"),
    (2, "06-01-2011", 300.4, "Exercise", "Gymnastics Pro", "cash"),
    (3, "06-05-2011", 100.0, "Gymnastics", "Rings", "credit"),
    (4, "12-17-2011", 300.0, "Team Sports", "Field", "cash"),
    (5, "02-14-2011", 200.0, "Gymnastics", None, "cash"),
    (6, "06-05-2011", 100.0, "Exercise", "Rings", "credit"),
    (7, "12-17-2011", 300.0, "Team Sports", "Field", "cash"),
    (8, "02-14-2011", 200.0, "Gymnastics", None, "cash")
]

df = spark.createDataFrame(data, ["id", "tdate", "amount", "category", "product", "spendby"])
df.show()





data2 = [
    (4, "12-17-2011", 300.0, "Team Sports", "Field", "cash"),
    (5, "02-14-2011", 200.0, "Gymnastics", None, "cash"),
    (6, "02-14-2011", 200.0, "Winter", None, "cash"),
    (7, "02-14-2011", 200.0, "Winter", None, "cash")
]

df1 = spark.createDataFrame(data2, ["id", "tdate", "amount", "category", "product", "spendby"])
df1.show()






data4 = [
    (1, "raj"),
    (2, "ravi"),
    (3, "sai"),
    (5, "rani")
]



cust = spark.createDataFrame(data4, ["id", "name"])
cust.show()

data3 = [
    (1, "mouse"),
    (3, "mobile"),
    (7, "laptop")
]

prod = spark.createDataFrame(data3, ["id", "product"])
prod.show()


# Register DataFrames as temporary views
df.createOrReplaceTempView("df")
df1.createOrReplaceTempView("df1")
cust.createOrReplaceTempView("cust")
prod.createOrReplaceTempView("prod")

print("=========DONE GOOD TO GO BELOW======")
print()
print("===featch only 2 records i.e-> id and tdate from df====")
spark.sql("select id,tdate from df").show()
print()
print("===featch all the data by filtering catagory = exercise")
spark.sql("select * from df where category='Exercise'").show()
print()
print("==id tdate category and spendby where catagory = exercise and spendby=cash ")
spark.sql("select id,tdate,category,spendby from df where category='Exercise' and spendby='cash'").show()

print()
print("===featch all the data by filtering catagory = exercise and gymnastics ")
spark.sql("select * from df where category in ('Exercise','Gymnastics')").show()
print()
print("===featch all the data by filtering product contains gymnastics")
spark.sql("select * from df where product like '%Gymnastics%'").show()
print()
print("===featch all the data by filtering catagory not like operator exercise by like filter")
spark.sql("select * from df where category not like '%Exercise%'").show()
print()
print("===featch all the data by filtering catagory != exercise by not operator")
spark.sql("select * from df where category !='Exercise'").show()
print()
print("===featch all the data by filtering catagory != exercise and gymnastics('not in operator' ")
spark.sql("select * from df where category not in ('Exercise','Gymnastics')").show()
print()
print("featch values from table where product = null ('is- operator')")
spark.sql("select * from df where product is null").show()
print()
print("featch values from table where product != null ('is not- operator')")
spark.sql("select * from df where product is not null").show()
print()
print("max of id")
spark.sql("select max(id) from df").show()
print()
print("min of id")
spark.sql("select min(id) from df").show()
print()
print("total row count")
spark.sql("select count(1) from df").show()
print()
print("create column or assign value if spendby=cash then 1 else 0")
spark.sql("select *,case when spendby='cash' then 1 else 0 end as status from df").show()
print()
print("===concat id,category column('concat 2 columns')===")
spark.sql("select id,category,concat(id,'-',category) as condata from df").show()
print()
print("===concat id,category,product column('concat 3 columns')===")
spark.sql("select id,category,product,concat_ws('-',id,category,product) as condata from df").show()
print()
print("==================lower converts a entire collumn to lower case==============")
spark.sql("select category,lower(category)from df").show()
print()
print()
print("==================upper converts a entire collumn to upper case==================")
spark.sql("select category,upper(category)from df").show()
print()
print("==============ceil refers to rounding to a upper value 20.5->21==============")
spark.sql("select amount,ceil(amount) as ceil from df").show()
print()
print("=================round converts to nearest integer 20.4->20 20.8->21==============")
spark.sql("select amount,round(amount) as round from df").show()
print()
print("==============replace null by command is coalesce==============")
spark.sql("select product,coalesce(product,'NA') as nullrep from df").show()
print()
print("==============replace null by command is coalesce==============")
spark.sql("select product,coalesce(product,'NA')from df").show()
print()
print("==============trim space by trim command==============")
spark.sql("select trim(product)from df").show()
print()
print("==============picking unique values by distinct command==============")
spark.sql("select distinct category from df").show()
print()
print("==============distinct in multiple columns==============")
spark.sql("select distinct category,spendby from df ").show()
print()
print("==============substring==============")
spark.sql("select substring(product,1,10) as substring  from df").show()
print()
print("==============split==============")
spark.sql("select product,split(product,' ')[0] as split from df").show()
print()
print("==============union all==============")
spark.sql("select * from df union all select * from df1").show()
print()
print("==============union-remove dulpicate and joins the table==============")
spark.sql("select * from df union select * from df1").show()
print()
print("=======================sum================")
spark.sql("select category,sum(amount) as sum from df group by category").show()
print()
print("=======================sum-multi-column===============")
spark.sql("select category,spendby,sum(amount) as total from df group by category,spendby").show()
print()
print("=======================sum + count+multi-column================")
spark.sql("select category,spendby,sum(amount) as cnt,count(amount) from df group by category,spendby").show()
print()
print("==============max-amount==============")
spark.sql("select category,max(amount) from df group by category").show()
print()
print("==============min-amount==============")
spark.sql("select category,min(amount) from df group by category").show()
print()
print()
print("==============orderby-by defualt its ascending==============")
spark.sql("select category,max(amount) from df group by category order by category").show()
print()
print("==============orderby-decending==============")
spark.sql("select category,max(amount) from df group by category order by category desc").show()
print()
print("##############-Window function-################")
print()
print("==============using row-number==============")
spark.sql("SELECT category,amount,row_number() OVER ( partition by category order by amount desc ) AS row_number FROM df").show()
print()
print("using rank")
spark.sql("SELECT category,amount,rank() OVER ( partition by category order by amount desc ) AS rank FROM df").show()
print()
print("==============using dence-rank==============")
spark.sql("SELECT category,amount,dense_rank() OVER ( partition by category order by amount desc ) AS dense_rank FROM df").show()
print()
print("==============WINDOW-LEAD-FUNCTION==============")
print()
print("==============using lead==============")
spark.sql("SELECT category,amount,lead(amount) OVER ( partition by category order by amount desc ) AS lead FROM df").show()
print()
print("==============using lag==============")
spark.sql("SELECT category,amount,lag(amount) OVER ( partition by category order by amount desc ) AS lag FROM df").show()
print()
print("==============HAVING FUNCTION==============")
print()
spark.sql("select category,count(category) as cnt from df group by category having count(category)>1").show()
print()
print("joins")
print()
print("==================join================")
spark.sql("select a.*,b.product from cust a join prod b on a.id=b.id").show()
print()
print("==============left-join===========")
spark.sql("select a.*,b.product from cust a left join prod b on a.id=b.id").show()
print()
print("============right-join===============")
spark.sql("select a.*,b.product from cust a right join prod b on a.id=b.id").show()
print()
print("=================full join===============")
spark.sql("select a.*,b.product from cust a full join prod b on a.id=b.id").show()
print()
print("============anti join================")
spark.sql("select a.* from cust a left anti join prod b on a.id=b.id").show()
print()