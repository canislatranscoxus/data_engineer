'''
script      : test_end_to_end.py.py

description : this is the unit test for End to End pipeline

usage       :
    cd /home/art/git_x/data_engineer/spark/pets
    pytest --verbose -s test/test_end_to_end.py
'''

import logging
import shutil

import pytest
from pyspark.testing import assertDataFrameEqual
import runpy


from src.main       import get_args, run


import pyspark
import pyspark.sql.functions as F
from pyspark.sql            import SparkSession
from pyspark.sql.functions  import col, explode, udf
from pyspark.sql.types      import Row, StringType, LongType, ArrayType

#import src.main

@pytest.fixture( )
def run_pipeline(monkeypatch):
    #runpy.run_module("src.main", run_name="__main__")
    monkeypatch.setattr("sys.argv",
        ["main.py",
         '--pets_raw_path'   , '/home/art/git_x/data_engineer/spark/pets/data/input/pets_raw.csv',
         '--pets_clean_path' , '/home/art/git_x/data_engineer/spark/pets/data/quality/pets_clean',
         '--pets_errors_path', '/home/art/git_x/data_engineer/spark/pets/data/quality/pets_errors'
        ]
    )
    run()


def test_clean( run_pipeline ):
    spark = (SparkSession.builder
             .appName('test_pets')
             .getOrCreate()
             )

    dir_path = '/home/art/git_x/data_engineer/spark/pets/data'

    actual_path   = f'{dir_path}/quality/pets_clean/*.csv'
    expected_path = f'{dir_path}/expected/pets_clean.csv'

    df_actual = ( spark.read.format('csv')
          .option('header', 'true')
          .option('inferSchema', 'true')
          .option('sep', ',')  # Optional: specify a custom delimiter if not a comma
          .load( actual_path )
          )

    df_expected = ( spark.read.format('csv')
          .option('header', 'true')
          .option('inferSchema', 'true')
          .option('sep', ',')  # Optional: specify a custom delimiter if not a comma
          .load( expected_path )
          )

    df_actual.show( 10, False )
    df_expected.show( 10, False )

    assertDataFrameEqual(
        df_actual,
        df_expected,
        checkRowOrder=False,
        rtol=1e-5,  # optional tolerance for floating-point columns
    )



def test_errors( run_pipeline ):
    spark = (SparkSession.builder
             .appName('test_pets')
             .getOrCreate()
             )

    dir_path = '/home/art/git_x/data_engineer/spark/pets/data'

    actual_path   = f'{dir_path}/quality/pets_errors/*.csv'
    expected_path = f'{dir_path}/expected/pets_errors.csv'

    df_actual = ( spark.read.format('csv')
          .option('header', 'true')
          .option('inferSchema', 'true')
          .option('sep', ',')  # Optional: specify a custom delimiter if not a comma
          .load( actual_path )
          )

    df_expected = ( spark.read.format('csv')
          .option('header', 'true')
          .option('inferSchema', 'true')
          .option('sep', ',')  # Optional: specify a custom delimiter if not a comma
          .load( expected_path )
          )

    df_actual.show( 10, False )
    df_expected.show( 10, False )

    assertDataFrameEqual(
        df_actual,
        df_expected,
        checkRowOrder=False
        #, rtol=1e-5,  # optional tolerance for floating-point columns
    )



