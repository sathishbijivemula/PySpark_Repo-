import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, substring_index

from lib.logger import Log4J

if __name__=='__main__':
    spark = SparkSession\
                .builder\
                .master('local[3]')\
                .appName('LogFileDemo') \
                .config("spark.jars.packages", "org.apache.spark:spark-avro_2.12:3.4.3") \
                .getOrCreate()

    file_df=spark.read\
            .format('text')\
            .load('E:\\LogFileDemo\\data\\apache_logs.txt')
    #file_df.printSchema()
    log_reg = r'^(\S+) (\S+) (\S+) \[([\w:/]+\s[+\-]\d{4})\] "(\S+) (\S+) (\S+)" (\d{3}) (\S+) "(\S+)" "([^"]*)'
    logsdf=file_df.select(regexp_extract('value',log_reg,0).alias('ip'),
                        regexp_extract('value',log_reg,4).alias('date'),
                        regexp_extract('value',log_reg,6).alias('request'),
                        regexp_extract('value', log_reg, 10).alias('referrer'))
    #logsdf.printSchema()
    (logsdf\
        .where("trim(referrer)!='-'")\
        .withColumn('refferer',substring_index('referrer','/',3))\
        .groupBy('referrer')\
        .count().show(100))