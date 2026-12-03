'''
script      : test_main.py

description : this is the unit test for main file

usage       :
    cd /home/art/git_x/data_engineer/spark/pets
    pytest --verbose -s test/test_main.py



    python -m pytest -v -s -k test_get_args_defaults test/test_main.py
'''

# import shutil
# from pathlib import Path
# import logging

import pytest
import runpy
from unittest.mock  import MagicMock

from src.main       import get_args, run


def test_get_args_defaults():
    args = get_args( [] )

    assert args.pets_raw_path.endswith   ( "pets_raw.csv" )
    assert args.pets_clean_path.endswith ( "pets_clean"   )
    assert args.pets_errors_path.endswith( "pets_errors"  )



def test_get_args_custom_flags():
    args = get_args([
        "-r", "gs://bucket/raw.csv",
        "-c", "gs://bucket/clean",
        "-e", "gs://bucket/errors",
    ])

    assert args.pets_raw_path == "gs://bucket/raw.csv"
    assert args.pets_clean_path == "gs://bucket/clean"
    assert args.pets_errors_path == "gs://bucket/errors"


def test_run_invokes_etl_and_returns_status(monkeypatch):
    monkeypatch.setattr(
        "sys.argv",
        ["main.py", "-r", "in.csv", "-c", "clean", "-e", "err"],
    )

    mock_etl_instance = MagicMock()
    mock_etl_instance.run.return_value = 0
    mock_etl_cls = MagicMock(return_value=mock_etl_instance)
    monkeypatch.setattr("src.main.Etl", mock_etl_cls)

    status = run()

    assert status == 0
    mock_etl_cls.assert_called_once_with()
    mock_etl_instance.run.assert_called_once_with("in.csv", "clean", "err")


def test_run_function(monkeypatch):
    monkeypatch.setattr("sys.argv", ["main.py", "-r", "in.csv", "-c", "clean", "-e", "err"])

    mock_etl = MagicMock()
    mock_etl.run.return_value = 0
    monkeypatch.setattr("src.main.Etl", MagicMock(return_value=mock_etl))

    assert run() == 0
    mock_etl.run.assert_called_once_with("in.csv", "clean", "err")


def test_dunder_main_entrypoint(monkeypatch):
    monkeypatch.setattr("sys.argv", ["main.py", "-r", "in.csv", "-c", "clean", "-e", "err"])

    mock_etl = MagicMock()
    mock_etl.run.return_value = 0
    monkeypatch.setattr("src.Etl.Etl", MagicMock(return_value=mock_etl))

    runpy.run_module("src.main", run_name="__main__")

    mock_etl.run.assert_called_once_with("in.csv", "clean", "err")