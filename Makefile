.PHONY: setup lint test up down logs bench
setup:
	python3.12 -m venv .venv
	.venv/bin/python -m pip install -e '.[dev,bench]'
lint:
	.venv/bin/ruff check src tests benchmarks scripts
	.venv/bin/ruff format --check src tests benchmarks scripts
	.venv/bin/mypy src
test:
	.venv/bin/pytest --cov=nexuskv --cov-report=term-missing
up:
	docker compose up --build -d --wait
down:
	docker compose down
logs:
	docker compose logs -f --tail=50
bench:
	PATH="$(CURDIR)/.venv/bin:$$PATH" scripts/bench-standalone.sh
