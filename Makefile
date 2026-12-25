# Local workflow without Airflow. On Windows run the python commands directly (see README).
.PHONY: install up down bootstrap daily docs lint test reset

THROUGH ?= 2018-08-25

install:
	pip install -r requirements.txt

up:
	docker compose up -d --build

down:
	docker compose down

bootstrap:
	python -m pipeline bootstrap --through $(THROUGH)

daily:
	python -m pipeline daily

docs:
	cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir . --port 8081

lint:
	cd dbt && sqlfluff lint models tests
	python -m pyflakes ingestion pipeline airflow/dags scripts

test:
	python -m scripts.check_incremental_matches_full
	cd dbt && dbt test --profiles-dir .

reset:
	python -m pipeline reset
