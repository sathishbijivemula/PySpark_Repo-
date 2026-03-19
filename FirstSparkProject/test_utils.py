from unittest import TestCase
from pyspark.sql import SparkSession
from lib.utils import get_spark_app_config, survey_load_df, survey_transform_df

class UtilsTestCase(TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = SparkSession.builder \
            .master('local[3]') \
            .appName('HelloSparkTest')\
            .getOrCreate()

    def test_data_file_loading(self):
        sample_df = survey_load_df(self.spark, 'data/sample.csv')
        result_count = sample_df.count()
        self.assertEqual(result_count,9,"Record count should be equal to 9")

    def test_country_by_count(self):
        sample_df = survey_load_df(self.spark, 'data/sample.csv')
        count_list = survey_transform_df(sample_df).collect()
        count_dict = dict()
        for row in count_list:
            count_dict[row['Country']] = row['count']
        self.assertEqual(count_dict['United States'],4,'Count for US should be 4')
        self.assertEqual(count_dict['United Kingdom'], 4, 'Count for UK should be 1')



    @classmethod
    def  tearDownClass(cls):
        cls.spark.stop()