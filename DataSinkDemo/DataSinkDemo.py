import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import spark_partition_id
from lib.logger import Log4J


if __name__=='__main__':
    spark = SparkSession\
                .builder\
                .master('local[3]')\
                .appName('HeloSparkSQL')\
                .config("spark.jars.packages", "org.apache.spark:spark-avro_2.12:3.4.3") \
                .getOrCreate()
    logger = Log4J(spark)

    flightTimeParquetDf = spark.read \
        .format('parquet') \
        .load('data/flight-time.parquet')
    partionedDf = flightTimeParquetDf.repartition(5)
    """
    flightTimeParquetDf.write\
                    .format('json')\
                    .mode('overwrite')\
                    .option('path','dataSink/avro/')\
                    .save()
    #logger.info("NO of partitions"+ str(flightTimeParquetDf.rdd.getNumPartitions()))
    #flightTimeParquetDf.groupBy(spark_partition_id()).count().show()


    partionedDf = flightTimeParquetDf.repartition(5)
    logger.info("NO of partitions" + str(partionedDf.rdd.getNumPartitions()))
    partionedDf.groupBy(spark_partition_id()).count().show()
    """
    partionedDf.write\
                    .format('avro')\
                    .mode('overwrite')\
                    .option('path','dataSink/avro/')\
                    .partitionBy('OP_CARRIER','ORIGIN')\
                    .save()