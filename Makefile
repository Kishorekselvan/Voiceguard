.PHONY: run start demo evaluate run-ai test lint down

SHELL := bash
EVAL_PROJECT ?= voiceguard

run:
	EVAL_PROJECT=$(EVAL_PROJECT) bash scripts/run_eval.sh

start:
	EVAL_PROJECT=$(EVAL_PROJECT) bash scripts/start_stack.sh

demo:
	EVAL_PROJECT=$(EVAL_PROJECT) bash scripts/run_demo.sh

evaluate:
	EVAL_PROJECT=$(EVAL_PROJECT) bash scripts/run_eval.sh

run-ai:
	AI_PROVIDER=groq AI_ENABLED=true AI_REQUIRED=true GROQ_GUARD_ENABLED=true docker compose up --build -d --wait

test:
	docker build -f Dockerfile.dev -t voiceguard:dev .
	docker run --rm --network none voiceguard:dev pytest -m "not integration" -q

lint:
	docker build -f Dockerfile.dev -t voiceguard:dev .
	docker run --rm --network none voiceguard:dev ruff check src tests scripts benchmarks

down:
	docker compose -p $(EVAL_PROJECT) -f docker-compose.yml -f docker-compose.override.yml down --remove-orphans
