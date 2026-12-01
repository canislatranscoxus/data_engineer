'''
script      : test_Extractor.py

description : this is the unit test for Extractor class

usage       :
    cd /home/art/git_x/data_engineer/spark/pets
    pytest --verbose -s test/test_Extractor.py
'''

import logging
import pytest

from pyspark.errors.exceptions.captured import AnalysisException
from pyspark.sql import SparkSession
from src.Extractor import Extractor



#@pytest.mark.xfail( strict = False, reason="parameter must be a spark session" )
def test_extract_init( ):
    spark = None
    with pytest.raises( TypeError, match = 'spark is not a SparkSession' ):
        extractor = Extractor(spark)





def test_extract_path_not_found(caplog):
    spark = (
        SparkSession.builder
        .appName("test_pets")
        .getOrCreate()
    )
    extractor = Extractor(spark)
    bad_path = "/bad/file/does/not_exist.csv"

    with caplog.at_level(logging.ERROR):
        with pytest.raises(AnalysisException, match=r"(?i)path does not exist"):
            extractor.extract(bad_path)

    assert any("Extractor.extract(), error:" in r.message for r in caplog.records)





def test_extract( ):
    logging.log( logging.INFO, msg = 'test_Extractor.test_extract() ... begin' )

    spark = (SparkSession.builder
             .appName('test_pets')
             .getOrCreate()
             )

    extractor = Extractor( spark )

    file_path = '/home/art/git_x/data_engineer/spark/pets/data/input/pets_raw.csv'
    df = extractor.extract( file_path )

    assert df != None
    assert df.count() == 11

    df.show()
    logging.log( logging.INFO, msg = 'test_Extractor.test_extract() ... end' )




