import json
import logging

class Loader:

    def load( self, my_dict ):
        try:
            print( 'Loader.load() ...' )
            print( my_dict )

            my_dict[ 'pets_clean'  ].write.mode( 'overwrite' ).options( header='true' ).option("dateFormat", "yyyy-MM-dd").csv( my_dict[ 'pets_clean_path'  ] )
            my_dict[ 'pets_errors' ].write.mode( 'overwrite' ).options( header='true' ).option("dateFormat", "yyyy-MM-dd").csv( my_dict[ 'pets_errors_path' ] )

        except Exception as e:
            logging.error( 'Loader.load(), error: {}'.format( e ) )
            raise

    def __init__(self):
        pass