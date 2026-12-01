import json
import logging

class Loader:


    def load_many( self, my_dict ):
        # This method take as input a dictionary with pysaprk data frames and some options, and save them to file disk.
        try:
            print( 'Loader.load_many() ...' )
            print( my_dict )

            # loop dictionary
            for df_name, d in my_dict.items():
                self.load( d[ 'df' ], d[ 'file_path' ] )

        except Exception as e:
            logging.error( 'Loader.load_many(), error: {}'.format( e ) )
            raise


    def load( self, df, file_path ):
        # Write a pyspark dataframe to disk.
        try:
            print( 'Loader.load() ...' )
            df.write.mode( 'overwrite' ).options( header='true' ).option("dateFormat", "yyyy-MM-dd").csv( file_path )

        except Exception as e:
            logging.error( 'Loader.load(), error: {}'.format( e ) )
            raise


    def __init__(self):
        pass