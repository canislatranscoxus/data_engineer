import logging
import findspark

findspark.init()

import pyspark
from pyspark.sql            import SparkSession
from pyspark.sql.functions  import col, explode, udf
from pyspark.sql.types      import Row, StringType, LongType, ArrayType

from Extractor      import Extractor
from Transformer    import Transformer
from Loader         import Loader

class Etl:

    def create_spark_session(self):
        try:
            spark = (SparkSession.builder
                     .appName('pets')
                     .getOrCreate()
                     )
            return spark
        except Exception as e:
            logging.error('Etl.create_spark_session(), error: {}'.format(e))
            raise

    def extract(self, pets_raw_path ):
        try:
            df = self.extractor.extract( pets_raw_path )
            return df
        except Exception as e:
            logging.error( 'Etl.extract(), error: {}'.format( e ) )
            raise

    def transform(self, df ):
        # this method take as input the raw pets dataframe, and return a dictionary with two dataframes, one is the pets_clean and the other pets_errors.
        try:
            df_dict = {
                'pets_clean' : None,
                'pets_errors': None,
            }

            return df_dict
        except Exception as e:
            logging.error( 'Etl.transform(), error: {}'.format( e ) )
            raise


    def load(self, df_dict, pets_clean_path, pet_errors_path ):
        try:
            pass
        except Exception as e:
            logging.error( 'Etl.load(), error: {}'.format( e ) )
            raise


    def run( self, pets_raw_path, pets_clean_path, pet_errors_path ):
        try:

            df = self.extract( pets_raw_path )
            my_dict= self.transform( df )
            self.load( my_dict, pets_clean_path, pet_errors_path )

        except Exception as e:
            logging.error( 'Etl.run(), error: {}'.format( e ) )
            raise


    def __init__(self):
        try:
            self.spark       = self.create_spark_session()

            self.extractor   = Extractor( self.spark )
            self.transformer = Transformer()
            self.loader      = Loader()

        except Exception as e:
            logging.error( 'Etl.__init__(), error: {}'.format(e))
            raise
