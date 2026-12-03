#!/bin/bash
git status --short
git add -A
git commit -m "fix: typage mypy (to_utc_dt, annotations), registry et config ruff/mypy"
git push
