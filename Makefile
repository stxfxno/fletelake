# Atajos (Git Bash / Linux / Mac). En PowerShell usa los comandos de docker compose del README.
RUN = docker compose run --rm app

.PHONY: build generate silver gold quality pipeline test dashboard airflow clean

build:
	docker compose build

generate:
	$(RUN) python -m generator.generate_data --scale 0.2 --out data/bronze

silver:
	$(RUN) python -m jobs.bronze_to_silver

gold:
	$(RUN) python -m jobs.silver_to_gold

quality:
	$(RUN) python -m jobs.check_quality

pipeline: generate silver gold quality

test:
	$(RUN) python -m pytest -q

dashboard:
	docker compose up dashboard

airflow:
	docker compose up airflow

clean:
	rm -rf data spark-warehouse
