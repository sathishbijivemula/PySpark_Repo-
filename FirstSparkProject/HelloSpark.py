import sys

from pyspark.sql import  *
from lib.logger import Log4J
from lib.utils import get_spark_app_config, survey_load_df, survey_transform_df

if __name__=='__main__':
    conf = get_spark_app_config()
    spark = SparkSession.builder\
                .config(conf=conf)\
                .getOrCreate()

    logger = Log4J(spark)
    if len(sys.argv)!=2:
        logger.error("Usage :HelloSaprk <filename>")
        sys.exit(1)
    #logger.info('started running')
    #conf_out = spark.sparkContext.getConf()
    #logger.info(conf_out.toDebugString())

    survey_df = survey_load_df(spark, sys.argv[1])
    partitioned_df = survey_df.repartition(2)
    sur_df = survey_transform_df(partitioned_df)
    count_df = sur_df
    partitioned_df.show()
    #logger.info(count_df.collect())
    logger.info('Finished running')
    #spark.stop()
    input('Enter press')
