import sys
from pyspark.sql import SparkSession
from lib.logger import Log4J

if __name__=='__main__':
    spark = SparkSession\
                .builder\
                .master('local[3]')\
                .appName('HeloSparkSQL')\
                .getOrCreate()
    logger = Log4J(spark)

    if len(sys.argv)!=2:
        logger.error('Usage: Hello Spark SQL<filename>')
        sys.exit(-1)

    surveyDF = spark.read\
                .option('header','true')\
                .option('inferSchema','true')\
                .csv(sys.argv[1])
    surveyDF.createOrReplaceTempView('SurveyTbl')
    df = spark.sql('select Country,Age from SurveyTbl where Age<40 Group By Country')
    df.show()
