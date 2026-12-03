import logging
import pyspark
import pyspark.sql.functions as F
from pyspark.sql            import SparkSession
from pyspark.sql.functions  import col, explode, udf
from pyspark.sql.types      import Row, StringType, LongType, ArrayType


class Transformer(object):


    def get_clean_rows(self, df_raw):
        try:
            cols_to_drop = [ 'valid_pet_id', 'valid_email', 'dq_passed' ]
            df = ( df_raw
                   .filter( 'dq_passed = True' )
                   .drop( *cols_to_drop )
                 )
            return df

        except Exception as e:
            logging.error( 'Transformer.get_clean_data(), error: {}'.format(e))
            raise


    def get_errors_rows(self, df_raw):
        try:
            cols_to_drop = ['valid_pet_id', 'valid_email', 'dq_passed']
            df = ( df_raw
                   .filter( 'dq_passed = False' )
                   .drop(*cols_to_drop)
                 )

            return df

        except Exception as e:
            logging.error( 'Transformer.apply_validattion_rules(), error: {}'.format(e))
            raise


    def apply_validattion_rules(self, df_raw ):
        try:
            # apply rule pet_id column is not null
            df = df_raw.withColumn( 'valid_pet_id', F.expr( 'pet_id is not null' ) )

            # apply rule email column must be valid
            email_regex = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}$"
            df = df.withColumn( 'valid_email',
                F.expr( f'''
                    CASE 
                        WHEN email is null or trim( email ) = '' THEN False
                        WHEN TRIM(email) REGEXP '{email_regex}'  THEN TRUE
                        ELSE False
                    END
                ''' )
            )

            # classify the rows in dq_passed column.
            df = df.withColumn( 'dq_passed',
                F.expr( '''
                    CASE
                        WHEN valid_pet_id = True and valid_email = True THEN True
                        ELSE False
                    END
                ''' )
            )
            return df

        except Exception as e:
            logging.error( 'Transformer.apply_validattion_rules(), error: {}'.format(e))
            raise


    def transform(self, df_raw):
        try:
            df = self.apply_validattion_rules( df_raw )

            df_clean = self.get_clean_rows( df )
            df_errors = self.get_errors_rows( df )

            result = {
                'pets_clean' : { 'df' : df_clean  },
                'pets_errors': { 'df' : df_errors },
            }
            return result

        except Exception as e:
            logging.error( 'Transformer.transform(), error: {}'.format(e))
            raise

    def __init__(self):
        pass