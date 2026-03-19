import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as f
from lib.logger import Log4J


spark=SparkSession\
        .builder\
        .appName('AggregateDemo')\
        .master('local[3]')\
        .config("spark.jars.packages", "org.apache.spark:spark-avro_2.12:3.4.3")\
        .getOrCreate()
df = spark.read\
            .format('csv')\
            .option('header','true')\
            .option('inferSchema','true')\
            .load('data/invoices.csv')

#df.show(5)

# df.select(f.count('*').alias('Count'),
#           f.sum('Quantity').alias('Total Quantity'),
          # f.avg('UnitPrice').alias('Average Price'),
          # f.countDistinct('InvoiceNo').alias('Count Distint')).show()

#df.selectExpr(
              # 'count(*) as Count',
              # 'sum(Quantity) as TotalQuantity',
              #  'avg(UnitPrice) as AverageQuantity'  ).show()

df.createOrReplaceTempView('sales')
summary_sql=spark.sql ("""
            select Country,InvoiceNo, sum(Quantity) as TotalQuantity,round(sum(Quantity*UnitPrice),2) as InvoiceValue
              from sales 
              group by Country,InvoiceNo
            """)
summary_sql.show()

