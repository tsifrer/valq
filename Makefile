.DEFAULT_GOAL := all

.PHONY: install
install:
	uv sync --frozen --all-groups --all-packages --all-extras

.PHONY: format
format:
	uv run ruff format .
	uv run ruff check --fix .

.PHONY: lint
lint:
	uv run ruff check .
	uv run ruff format . --check

.PHONY: test
test:
	uv run pytest

.PHONY: all
all: lint test

.PHONY: clean
clean:
	rm -rf `find . -name __pycache__`
	rm -f `find . -type f -name '*.py[co]' `
	rm -f `find . -type f -name '*~' `
	rm -f `find . -type f -name '.*~' `
	rm -rf .cache
	rm -rf .pytest_cache
	rm -rf *.egg-info
	rm -rf build
