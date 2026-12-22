.PHONY: ipython beatporter dry-run build start stop ruff tests lint

ipython:
	uv run --frozen ipython

beatporter:
	export PYTHONPATH="$(pwd):$(pwd)/src" && uv run --frozen python src/beatporter.py

dry-run:
	export PYTHONPATH="$(pwd):$(pwd)/src" && uv run --frozen python src/beatporter.py --dry-run

build:
	docker buildx build --platform linux/amd64 -t beatporter:latest .

start:
	./bin/dev/docker-start.sh

stop:
	./bin/dev/docker-stop.sh

ruff:
	uv run ruff check --fix

tests:
	PYTHONPATH="$(pwd):$(pwd)/src" uv run pytest ./tests/core/ --cov=./src --cov-report=term-missing

# Fix what can be fixed, then fail on anything left
lint:
	uv run ruff format ./src ./tests
	uv run ruff check --fix ./src ./tests
	uv run mypy --config-file pyproject.toml ./src ./tests
	uv run interrogate ./src ./tests
