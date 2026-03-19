import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as f
from pyspark.sql.functions import weekofyear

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

#print(df.columns)
NumInvoices=f.count("InvoiceNo").alias("NumInvoices")
TotalQuantity=f.sum('Quantity').alias('TotalQuantity')
InvoiceValue=f.expr("round(sum(Quantity*UnitPrice),2) as InvoiceValue")
summary=df\
    .withColumn('InvoiceDate',f.to_date(f.col('InvoiceDate'),'dd-MM-yyyy H.mm'))\
    .where("year(InvoiceDate)==2010")\
    .withColumn('WeekNumber',f.weekofyear("InvoiceDate"))\
    .groupBy('Country',"WeekNumber")\
    .agg(NumInvoices,TotalQuantity,InvoiceValue
         )


summary.coalesce(1)\
        .write\
        .format('parquet')\
        .mode('overwrite')\
        .save('output')
#summary.show()

running_total_window = (Window\
                        .partitionBy('Country')\
                        .orderBy('WeekNumber')\
                        .rowsBetween(Window.unboundedPreceding,Window.currentRow))
summary.withColumn('RunningTotal',f.sum('InvoiceValue').over(running_total_window))\
        .show()
