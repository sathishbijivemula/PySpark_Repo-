import configparser
from pyspark import SparkConf

def get_spark_app_config():
    spark_conf = SparkConf()
    config = configparser.ConfigParser()
    config.read('spark.config')

    for (key,values) in config.items("SPARK_APP_CONFIGS"):
        spark_conf.set(key,values)
    return spark_conf

def survey_load_df(spark, data):
    return spark.read\
        .option("header","true")\
        .option('inferSchema','true')\
        .csv(data)
def survey_transform_df(survey_df):
    return survey_df\
                            .where('Age > 40')\
                            .select('Age','Gender','Country','state')\
                            .groupBy('Country')\
                            .count()
