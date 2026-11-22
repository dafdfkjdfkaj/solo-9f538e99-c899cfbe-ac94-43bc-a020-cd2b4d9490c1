PY ?= python3
VENV ?= .venv
BIN := $(VENV)/bin

.PHONY: install dev-install test lint trial docker-up docker-down clean

install:
	$(PY) -m venv $(VENV)
	$(BIN)/pip install -r requirements.txt

dev-install:
	$(PY) -m venv $(VENV)
	$(BIN)/pip install -r requirements-dev.txt

test:
	$(BIN)/python -m pytest -q

trial:
	$(BIN)/python scripts/trial_live.py

serve:
	$(BIN)/uvicorn app.main:app --host 0.0.0.0 --port 8000

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down

clean:
	rm -rf data .pytest_cache
