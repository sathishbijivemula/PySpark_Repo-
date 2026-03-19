import sys
from pyspark.sql import SparkSession
from lib.logger import Log4J

if __name__=='__main__':
    spark = SparkSession\
                .builder\
                .master('local[3]')\
                .appName('SparkSchemaDemo')\
                .getOrCreate()
    logger = Log4J(spark)
    DDlSchema = """FL_DATE DATE, OP_CARRIER STRING, OP_CARRIER_FL_NUM INT, ORIGIN STRING, ORIGIN_CITY_NAME STRING, DEST STRING, DEST_CITY_NAME STRING, CRS_DEP_TIME INT, DEP_TIME INT, WHEELS_ON INT, TAXI_IN INT, CRS_ARR_TIME INT, ARR_TIME INT, CANCELLED INT, DISTANCE INT"""
    flightTimeCsvDf = spark.read\
            .format('csv')\
            .option('header','true')\
            .option('inferSchema','true')\
            .load('data/flight-time.csv')
    #flightTimeCsvDf.show(5)
    logger.info('csv schema:'+ flightTimeCsvDf.schema.simpleString())

    flightTimeJsonDf = spark.read \
        .format('json') \
        .schema(DDlSchema)\
        .load('data/flight-time.json')
    #flightTimeJsonDf.show(3)

    flightTimeParquetDf = spark.read \
        .format('parquet') \
        .schema(DDlSchema)\
        .load('data/flight-time.parquet')
    flightTimeParquetDf.printSchema()