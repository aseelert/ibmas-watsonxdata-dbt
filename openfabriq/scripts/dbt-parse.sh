#!/bin/sh
# dbt parse of the project with a placeholder key, as CI does: checks models, refs and macros without a
# connection to watsonx.data. No secret (the key is a fixed placeholder).
set -eu
[ -f .env ] || cp .env.example .env
WXD_API_KEY=ci-placeholder PATH="$PWD/.venv/bin:$PATH" bash scripts/02_dbt_env.sh parse --no-version-check
