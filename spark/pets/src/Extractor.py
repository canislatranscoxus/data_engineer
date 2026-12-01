import logging
import pandas as pd

import findspark
findspark.init()

import pyspark
from pyspark.sql            import SparkSession


class Extractor:

    def extract( self, pets_raw_path):
        try:
            df = ( self.spark.read.format( 'csv' )
                  .option( 'header', 'true' )
                  .option( 'inferSchema', 'true' )
                  .option('sep', ',')  # Optional: specify a custom delimiter if not a comma
                  .load( pets_raw_path )
                  )

            return df
        except Exception as e:
            logging.error( 'Extractor.extract(), error: {}'.format(e))
            raise


    def __init__(self, spark ):
        try:
            #if type( spark ) == SparkSession:
            if isinstance(spark, SparkSession):
                self.spark = spark
            else:
                raise TypeError( 'spark is not a SparkSession')

        except Exception as e:
            logging.error( 'Extractor.__init__(), error: {}'.format(e))
            raise
