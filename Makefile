.PHONY: check test test-int up up-bi down

check:
	uv run poe check

test:
	uv run poe test

test-int:
	uv run poe test-int

up:
	docker compose up -d --build

up-bi:
	docker compose --profile bi up -d --build

down:
	docker compose --profile bi down
