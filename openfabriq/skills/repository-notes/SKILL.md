---
name: repository-notes
description: What ibmas-watsonxdata-dbt is, what the factory can and cannot run for it, and the rules every agent follows here. Read before the first change or verdict.
---

# ibmas-watsonxdata-dbt in the factory

The repository is a public IBM watsonx.data medallion demo and workshop (dbt, Spark, cpdctl, Confluent streaming, Airflow, OpenLineage, OpenMetadata, governance) for non-technical learners, with a MkDocs site. You work in a fresh checkout inside a Linux container with no access to the owner's machine, services or credentials.

- Read CLAUDE.md first: `bin/demo` is the entry point, dbt only through `scripts/02_dbt_env.sh`, the dbt and Spark paths stay in parity.
- The factory cannot reach watsonx.data, MinIO, Spark or the Docker stacks, and has no credentials. Prove a change with the commands and by reading; say plainly in the pull request what must be run against the cluster.
- Docs are part of the product and the audience is non-technical: when behaviour changes, update the MkDocs page in plain, student-friendly words (2 to 6 sentences per concept).
- **This repository is public.** Never write an internal hostname, an employer-internal URL, a work e-mail address, a real customer's or colleague's name, a token, or anything copied from a real system. Examples use `example.com` and fictional names.
- The engine pushes and opens the pull request: never push, never change `.github/workflows/`, never commit `.venv/`, `node_modules/` or build output.
