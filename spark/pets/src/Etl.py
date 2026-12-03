import logging

import findspark
findspark.init()

import pyspark
from pyspark.sql            import SparkSession
from pyspark.sql.functions  import col, explode, udf
from pyspark.sql.types      import Row, StringType, LongType, ArrayType

from src.Extractor      import Extractor
from src.Transformer    import Transformer
from src.Loader         import Loader

class Etl:
    spark       = None
    extractor   = None
    transformer = None
    loader      = None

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
        # read the csv input file and return as output a pyspark dataframe
        try:
            df = self.extractor.extract( pets_raw_path )
            return df
        except Exception as e:
            logging.error( 'Etl.extract(), error: {}'.format( e ) )
            raise

    def transform(self, df ):
        # this method take as input the raw pets dataframe, and return a dictionary with two dataframes, one is the pets_clean and the other pets_errors.
        try:
            my_dict = self.transformer.transform( df )
            return my_dict
        except Exception as e:
            logging.error( 'Etl.transform(), error: {}'.format( e ) )
            raise


    def load(self, my_dict ):
        # this method take as input a dictionary with the dataframes and the target paths, and save the data as csv files.
        try:
            self.loader.load_many( my_dict )
        except Exception as e:
            logging.error( 'Etl.load(), error: {}'.format( e ) )
            raise


    def run( self, pets_raw_path, pets_clean_path, pets_errors_path ):
        try:

            df = self.extract( pets_raw_path )
            my_dict= self.transform( df )
            my_dict[ 'pets_clean'  ][ 'file_path' ] = pets_clean_path
            my_dict[ 'pets_errors' ][ 'file_path' ] = pets_errors_path
            self.load( my_dict  )
            return 0

        except Exception as e:
            logging.error( 'Etl.run(), error: {}'.format( e ) )
            #raise
            return 1


    def __init__(self):
        try:
            self.spark       = self.create_spark_session()
            self.extractor   = Extractor( self.spark )
            self.transformer = Transformer()
            self.loader      = Loader()

        except Exception as e:
            logging.error( 'Etl.__init__(), error: {}'.format(e))
            raise
