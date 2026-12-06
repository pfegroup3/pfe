#!/bin/bash

ruff check src tests airflow && ruff format --check src tests airflow
mypy src/pfe --ignore-missing-imports
python -m pytest --cov=pfe --cov-report=term --cov-fail-under=70 -q
