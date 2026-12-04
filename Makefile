.PHONY: lint test test-all up down demo benchmark

PYTHON := .venv/Scripts/python

lint:
	$(PYTHON) -m ruff check src tests datasets scripts benchmarks

test:
	$(PYTHON) -m pytest -m "not integration" -v

test-all:
	$(PYTHON) -m pytest -v

up:
	docker compose up --build -d

down:
	docker compose down -v

demo:
	docker compose up --build --abort-on-container-exit --exit-code-from demo

benchmark:
	$(PYTHON) scripts/run_benchmark.py
