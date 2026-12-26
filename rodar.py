"""Entrada do job no Databricks."""
import os
import sys

sys.path.insert(0, os.getcwd())

from vida.__main__ import main  # noqa: E402

main(*sys.argv[1:])
