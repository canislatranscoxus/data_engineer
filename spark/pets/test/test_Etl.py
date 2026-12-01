'''
script      : test_Etl.py

description : this is the unit test for Etl class

usage       :
    cd /home/art/git_x/data_engineer/spark/pets
    pytest --verbose -s test/test_Etl.py
'''

import shutil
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
