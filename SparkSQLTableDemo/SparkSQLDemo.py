import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import spark_partition_id
from lib.logger import Log4J


if __name__=='__main__':
    spark = SparkSession\
                .builder\
                .master('local[3]')\
                .appName('HeloSparkSQLTableDemo')\
                .config("spark.jars.packages", "org.apache.spark:spark-avro_2.12:3.4.3") \
                .enableHiveSupport()\
                .getOrCreate()
    logger = Log4J(spark)
    flightTimeParquetDf = spark.read\
                            .format('parquet')\
                            .load('data/flight-time.parquet')
    spark.sql('CREATE DATABASE IF NOT EXISTS AIRLINE_DB')
    spark.catalog.setCurrentDatabase('AIRLINE_DB')
    flightTimeParquetDf.write\
                    .format('csv')\
                    .mode('overwrite')\
                    .bucketBy(5,'ORIGIN','OP_CARRIER')\
                    .sortBy('ORIGIN','OP_CARRIER')\
                    .saveAsTable('flight_data_tbl')
    logger.info(spark.catalog.listTables('AIRLINE_DB'))
