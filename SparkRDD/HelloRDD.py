import sys
from collections import namedtuple
from logging import Logger

from lib.logger import Log4J
from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession

SurveyRecord = namedtuple('SurveyRecord',['Age','Gender','Country','State'])

if __name__ == '__main__':
    conf = SparkConf()\
            .setMaster('local[3]')\
            .setAppName("HelloRDD")
    #sc = SparkContext(conf=conf)

    spark = SparkSession\
            .builder\
            .config(conf=conf)\
            .getOrCreate()
    sc = spark.sparkContext
    logger = Log4J(spark)
    if len(sys.argv)!=2:
        logger.error("Usage: HelloSpark <filename>")
        sys.exit(-1)
    RDDlines = sc.textFile(sys.argv[1])
    #RDDlines.collect()
    partitionedRDDines = RDDlines.repartition(2)
    colsRDD = partitionedRDDines.map(lambda line:line.replace('"', '').split(","))
    selectRDD = colsRDD.map(lambda cols: SurveyRecord((cols[0]),cols[1],cols[2],cols[3]))
    filterRDD = selectRDD.filter(lambda r:r.Age<40)
    kvRDD = filterRDD.map(lambda r:(r.Country,1))
    countRDD = kvRDD.reduceByKey(lambda v1,v2: v1+v2)
    colsList = colsRDD.collect()
    for x in colsList:
        logger.info(x)
