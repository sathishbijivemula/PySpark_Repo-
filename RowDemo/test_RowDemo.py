from datetime import date
from symtable import Class
from unittest import TestCase
from pyspark.sql import SparkSession
from pyspark.sql.connect.functions import to_date
from pyspark.sql.types import *
from RowDemo import date_to_df
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

class RowDemoTestCase(TestCase):
    @classmethod
    def setUpClass(cls):
        spark = SparkSession \
            .builder \
            .master('local[3]') \
            .config("spark.jars.packages", "org.apache.spark:spark-avro_2.12:3.4.3") \
            .appName('RowDemo') \
            .getOrCreate()

        my_schema = StructType([
            StructField("ID", StringType()),
            StructField("EventDate", StringType())])
        my_rows = [Row("123", "04/05/2020"), Row("124", "4/5/2020"), Row("125", "04/5/2020"), Row("126", "4/05/2020")]
        my_rdd = spark.sparkContext.parallelize(my_rows, 2)
        my_df = spark.createDataFrame(my_rdd, my_schema)
    def test_dataType(self):
        rows = date_to_df(self.my_df,"M/d/y","EventDate").collect()
        for row in rows:
            self.assertIsInstance(row['EventDate'],date)
    def test_date_value(self):
        rows = date_to_df(self.my_df, "M/d/y", "EventDate").collect()
        for row in rows:
            self.assertIsInstance(row['EventDate'],date(2020,4,5))


