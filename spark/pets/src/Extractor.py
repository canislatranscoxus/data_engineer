import logging
import pandas as pd


class Extractor:

    def extract( self, pets_raw_path):
        try:
            df = ( self.spark.read.format( 'csv' )
                  .option( 'header', 'true' )
                  .option( 'inferSchema', 'true' )
                  .option('sep', ',')  # Optional: specify a custom delimiter if not a comma
                  .load( pets_raw_path )
                  )

            df.show( 10, False )

            return df
        except Exception as e:
            logging.error( 'Extractor.extract(), error: {}'.format(e))
            raise


    def __init__(self, spark ):
        try:
            self.spark = spark
        except Exception as e:
            logging.error( 'Extractor.__init__(), error: {}'.format(e))
            raise
