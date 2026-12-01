'''
script: main.py

description: This is the main script to run the Etl pipeline.

usage: Call this main script and pass the parameters for the
        pets_raw_path = input csv
        pets_clean_path = input csv
        pets_errors_path = input csv

    example:

    python main.py \
    --pets_raw_path    '/home/art/git_x/data_engineer/spark/pets/data/input/pets_raw.csv' \
    --pets_clean_path  '/home/art/git_x/data_engineer/spark/pets/data/quality/pets_clean' \
    --pets_errors_path '/home/art/git_x/data_engineer/spark/pets/data/quality/pets_errors'

'''


import argparse
from Etl import Etl

def get_args():
    parser = argparse.ArgumentParser(
        prog        = 'main',
        description = '''this script read arguments from console and run etl''',
        epilog      = '''register your pet now!
                      '''
        )

    parser.add_argument('-r', '--pets_raw_path'   , type = str, default = '/home/art/git_x/data_engineer/spark/pets/data/input/pets_raw.csv', help = 'path of input file pets_raw.csv'  )
    parser.add_argument('-c', '--pets_clean_path' , type = str, default ='/home/art/git_x/data_engineer/spark/pets/data/quality/pets_clean' , help = 'path of pets_clean.csv'           )
    parser.add_argument('-e', '--pets_errors_path', type = str, default ='/home/art/git_x/data_engineer/spark/pets/data/quality/pets_errors', help = 'path of pets_errors.csv'          )
    args = parser.parse_args()
    return args



if __name__ == "__main__":
    args = get_args()

    etl = Etl()
    etl.run( args.pets_raw_path, args.pets_clean_path, args.pets_errors_path )