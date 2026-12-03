'''
script      : test_Etl.py

description : this is the unit test for Etl class

usage       :
    cd /home/art/git_x/data_engineer/spark/pets
    pytest --verbose -s test/test_Etl.py
'''

import shutil
import pytest
from pathlib import Path

import logging


import pyspark
import pyspark.sql.functions as F
from pyspark.sql            import SparkSession
from pyspark.sql.functions  import col, explode, udf
from pyspark.sql.types      import Row, StringType, LongType, ArrayType

from src.Etl    import Etl


def test_Etl():
    logging.basicConfig(level=logging.INFO)

    dir_path         = '/home/art/git_x/data_engineer/spark/pets/data'
    pets_raw_path    = f'{dir_path}/input/pets_raw.csv'
    pets_clean_path  = f'{dir_path}/quality/pets_clean'
    pets_errors_path = f'{dir_path}/quality/pets_errors'

    etl = Etl()
    etl.run( pets_raw_path, pets_clean_path, pets_errors_path )

    pets_clean_file  = Path(f'{pets_clean_path}/_SUCCESS')
    pets_errors_file = Path(f'{pets_errors_path}/_SUCCESS')

    assert pets_clean_file.exists()  == True
    assert pets_errors_file.exists() == True


'''
def test_run_bad( caplog ):
    etl = Etl()
    errors = None

    # test
    with caplog.at_level(logging.ERROR):
        with pytest.raises( Exception, match="(?i)Unable to infer schema for CSV"):
            error1 = etl.run( None, None, None )

        with pytest.raises( Exception, match="(?i)path does not exist"):
            error2 = etl.run( '/bad/file/path', None, None )

    # get error msg from caplog
    error_messages = [
        record.message
        for record in caplog.records
        if record.levelno == logging.ERROR
    ]
    assert any(
        "Etl.run(), error:"              in msg or
        'Unable to infer schema for CSV' in msg or
        "path does not exist"            in msg
        for msg in error_messages
    )

    assert error1 != None and error1 != 0
    assert error2 != None and error2 != 0
    
    
'''


def test_run_bad( caplog ):
    etl    = Etl()
    error1 = etl.run( None, None, None )
    error2 = etl.run( '/bad/file/path', None, None )

    assert error1 != None and error1 != 0
    assert error2 != None and error2 != 0


def test_transform_bad( caplog ):
    etl = Etl()

    # test
    with caplog.at_level(logging.ERROR):
        with pytest.raises( Exception, match="'NoneType' object has no attribute 'withColumn'"):
            etl.transform( None )

    # get error msg from caplog
    error_messages = [
        record.message
        for record in caplog.records
        if record.levelno == logging.ERROR
    ]
    assert any(
        "Etl.transform(), error:"                 in msg or
        "'NoneType' object has no attribute 'withColumn'" in msg
        for msg in error_messages
    )


def test_load_bad( caplog ):
    etl = Etl()

    # test
    with caplog.at_level(logging.ERROR):
        with pytest.raises(AttributeError, match="'NoneType' object has no attribute 'items'"):
            etl.load( None )

    # get error msg from caplog
    error_messages = [
        record.message
        for record in caplog.records
        if record.levelno == logging.ERROR
    ]
    assert any(
        "Etl.load(), error:"                 in msg or
        "'NoneType' object has no attribute 'withColumn'" in msg
        for msg in error_messages
    )


