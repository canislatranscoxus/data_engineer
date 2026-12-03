'''
script      : test_Loader.py

description : this is the unit test for Loader class

usage       :
    cd /home/art/git_x/data_engineer/spark/pets
    pytest --verbose -s test/test_Loader.py
'''

import logging
import shutil
import pytest
from pathlib import Path


import pyspark
import pyspark.sql.functions as F
from pyspark.sql            import SparkSession
from pyspark.sql.functions  import col, explode, udf
from pyspark.sql.types      import Row, StringType, LongType, ArrayType

from src.Loader         import Loader



def test_load():
    spark = (SparkSession.builder
             .appName('test_pets')
             .getOrCreate()
             )

    # create small dataframe from memory data
    data = [
        {"name": "Angel Cat"       , "age": 3 },
        {"name": "Beauty Butterfly", "age": 2 }
    ]
    df = spark.createDataFrame(data)
    df.show()

    dir_path = '/home/art/git_x/data_engineer/spark/pets/data/tmp/test_load.csv'

    # delete our previous test folder if exist
    shutil.rmtree( dir_path, ignore_errors=True)

    # write df to a csv file
    loader = Loader()

    assert loader != None

    loader.load( df, dir_path )

    # verify a folder was created and inside a _SUCCESS file exist
    success_file = Path( f'{dir_path}/_SUCCESS' )
    assert success_file.exists() == True
    shutil.rmtree( dir_path, ignore_errors=True)


def test_load_bad( caplog):
    # test when df is None
    loader = Loader()

    with caplog.at_level(logging.ERROR):
        with pytest.raises(Exception, match="'NoneType' object has no attribute 'write'"):
            loader.load(None, 123)

    assert any("Loader.load(), error:" in record.message for record in caplog.records)


def test_load_many():
    spark = (SparkSession.builder
             .appName('test_pets')
             .getOrCreate()
             )

    # create small dataframe from memory data
    data_cars = [
        { 'brand' : 'Ferrari'    , 'model' : 'F40'        },
        { 'brand' : 'Lamborghini', 'model' : 'Murcielago' }
    ]
    data_helicopters = [
        { 'brand' : 'Boeing'    , 'model' : 'Chinook'        },
        { 'brand' : 'Lamborghini', 'model' : 'Alligator' }
    ]

    df_cars        = spark.createDataFrame( data_cars )
    df_helicopters = spark.createDataFrame( data_helicopters )

    df_cars.show()
    df_helicopters.show()

    dir_path = '/home/art/git_x/data_engineer/spark/pets/data/tmp/test_load_many/'
    cars_path = f'{dir_path}/cars.csv'
    helicopters_path = f'{dir_path}/helicopters.csv'

    my_dic = {
        'df_cars'        : { 'df': df_cars       , 'file_path' : cars_path        },
        'df_helicopters' : { 'df': df_helicopters, 'file_path' : helicopters_path }
    }

    # delete our previous test folder if exist
    shutil.rmtree( dir_path, ignore_errors=True)

    # write df to a csv file
    loader = Loader()
    loader.load_many( my_dic )

    # verify a folder was created and inside a _SUCCESS file exist
    cars_file = Path(f'{cars_path}/_SUCCESS')
    helicopters_file = Path( f'{helicopters_path}/_SUCCESS' )


    assert cars_file.exists()        == True
    assert helicopters_file.exists() == True
    shutil.rmtree( dir_path, ignore_errors=True )


def test_load_many_bad(caplog):
    loader = Loader()

    with caplog.at_level(logging.ERROR):
        with pytest.raises(AttributeError, match="'NoneType' object has no attribute 'items'"):
            loader.load_many(None)

    # get error msg from caplog
    error_messages = [
        record.message
        for record in caplog.records
        if record.levelno == logging.ERROR
    ]
    assert any(
        "Loader.load_many(), error:"                     in msg
        and "'NoneType' object has no attribute 'items'" in msg
        for msg in error_messages
    )


if __name__ == '__main__':
    test_load_many_bad()