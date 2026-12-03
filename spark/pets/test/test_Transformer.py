'''
script      : test_Transformer.py

description : this is the unit test for Transformer class

usage       :
    cd /home/art/git_x/data_engineer/spark/pets
    pytest --verbose -s test/test_Transformer.py
'''

import logging
import pytest

import pyspark
import pyspark.sql.functions as F
from pyspark.sql            import SparkSession
from pyspark.sql.functions  import col, explode, udf
from pyspark.sql.types      import Row, StringType, LongType, ArrayType

from src.Extractor      import Extractor
from src.Transformer    import Transformer


def test_transform():
    spark = (SparkSession.builder
             .appName('test_pets')
             .getOrCreate()
             )

    # create small dataframe from memory data
    data = [
        # pets_clean
        { 'pet_id' : 1, 'email' : 'atomic_ant@marabunta.mx' },
        { 'pet_id' : 2, 'email' : 'hornet@green.com'  },
        { 'pet_id' : 3, 'email' : 'black_widow@spyder.net' },

        # pets_errors
        { 'pet_id': 4, 'email':  None },
        { 'pet_id': 5, 'email':  '' },
        { 'pet_id': 6, 'email':  'xyz@@abc.uk'   },
    ]

    # create raw dataframe
    df_raw = spark.createDataFrame(data)
    df_raw.show()

    # apply transformation and get as result a dictionary with 2 dataframes
    transformer = Transformer()
    my_dic = transformer.transform( df_raw )

    # assert we have clean and errors dataframes
    pets_clean = my_dic[ 'pets_clean'  ][ 'df' ]
    pets_errors= my_dic[ 'pets_errors' ][ 'df' ]
    assert pets_clean.count()  == 3
    assert pets_errors.count() == 3

    # min and max id and put them in dictionaries
    dic_pets_clean  = pets_clean.selectExpr ( 'min( pet_id ) as min_id', 'max( pet_id) as max_id' ).first().asDict()
    dic_pets_errors = pets_errors.selectExpr( 'min( pet_id ) as min_id', 'max( pet_id) as max_id' ).first().asDict()

    # assert clean dataframe has 3 rows, and 1 <= pet_id <= 3
    assert dic_pets_clean[ 'min_id' ] == 1 and dic_pets_clean[ 'max_id' ] == 3

    # assert errors dataframe has 3 rows, and 4 <= pet_id <= 6
    assert dic_pets_errors[ 'min_id' ] == 4 and dic_pets_errors[ 'max_id' ] == 6




# test exception flow
def test_transform_bad( caplog ):
    pets_clean  = None
    pets_errors = None

    transformer = Transformer()


    # test
    with caplog.at_level(logging.ERROR):
        with pytest.raises( Exception, match="'NoneType' object has no attribute 'withColumn'"):
            my_dic = transformer.transform( None )

    # get error msg from caplog
    error_messages = [
        record.message
        for record in caplog.records
        if record.levelno == logging.ERROR
    ]
    assert any(
        "Transformer.transform(), error:"                 in msg or
        "Transformer.apply_validattion_rules(), error:"   in msg or
        "'NoneType' object has no attribute 'withColumn'" in msg
        for msg in error_messages
    )



def test_get_clean_rows_bad( caplog ):
    transformer = Transformer()

    # test
    with caplog.at_level(logging.ERROR):
        with pytest.raises( Exception, match="'NoneType' object has no attribute 'filter'"):
            df_clean_rows = transformer.get_clean_rows( None )


    # get error msg from caplog
    error_messages = [
        record.message
        for record in caplog.records
        if record.levelno == logging.ERROR
    ]
    assert any(
        "Transformer.get_clean_rows(), error:"            in msg or
        "'NoneType' object has no attribute 'filter'" in msg
        for msg in error_messages
    )


def test_get_errors_rows_bad( caplog ):
    transformer = Transformer()

    # test
    with caplog.at_level(logging.ERROR):
        with pytest.raises( Exception, match="'NoneType' object has no attribute 'filter'"):
            df_clean_rows = transformer.get_errors_rows( None )

    # get error msg from caplog
    error_messages = [
        record.message
        for record in caplog.records
        if record.levelno == logging.ERROR
    ]
    assert any(
        "Transformer.get_errors_rows(), error:"            in msg or
        "'NoneType' object has no attribute 'filter'" in msg
        for msg in error_messages
    )


