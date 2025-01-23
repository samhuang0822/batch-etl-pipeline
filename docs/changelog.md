# Changelog

- 2024-06-04: chore: scaffold batch etl repository
- 2024-06-19: chore: add project layout placeholders
- 2024-07-05: feat(data): add messy ecommerce source csvs
- 2024-07-16: feat(spark): add shared logging and session helpers
- 2024-07-19: feat(spark): implement raw csv bronze ingestion
- 2024-07-29: feat(spark): add silver cleaning joins and dedupe
- 2024-08-08: feat(spark): build gold analytics marts
- 2024-09-06: feat(dq): add data quality gate for silver and gold
- 2024-09-13: feat(airflow): add ecommerce batch etl dag
- 2024-10-03: chore: add airflow docker compose stack
- 2024-11-15: chore: add local pipeline runner scripts
- 2024-11-22: docs: document folder structure and dag graph
- 2024-11-25: chore: pin python dependencies
- 2024-11-26: refactor(spark): harden flexible timestamp parsing
- 2024-12-09: feat(dq): include referential integrity checks
- 2024-12-20: docs: expand interview walkthrough in readme
- 2025-01-03: chore: make airflow image install java for pyspark
- 2025-01-23: feat(analytics): emit daily sales csv snapshot
