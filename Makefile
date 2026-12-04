.PHONY: run run-ai test lint down

SHELL := bash

run:
	bash scripts/run_eval.sh

run-ai:
	AI_PROVIDER=groq AI_ENABLED=true AI_REQUIRED=true GROQ_GUARD_ENABLED=true docker compose up --build -d --wait

test:
	docker build -f Dockerfile.dev -t voiceguard:dev .
	docker run --rm --network none voiceguard:dev pytest -m "not integration" -q

lint:
	docker build -f Dockerfile.dev -t voiceguard:dev .
	docker run --rm --network none voiceguard:dev ruff check src tests scripts benchmarks

down:
	docker compose down --remove-orphans
