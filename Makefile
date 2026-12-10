.PHONY: install test test-spark lint demo run maintain charts mcp clean

# dev install with the MCP and charts extras
# instalación dev con los extras de MCP y gráficos
install:
	pip install -e ".[dev,mcp,charts]"

# test suite on Polars
# suite de tests sobre Polars
test:
	pytest

# same suite on Polars and Spark (needs Java 17)
# la misma suite sobre Polars y Spark (necesita Java 17)
test-spark:
	PITCH_TEST_SPARK=1 pytest

lint:
	ruff check . && ruff format --check .

# offline run with the test fixtures
# corrida offline con los fixtures de los tests
demo:
	pitch --lake lake-demo run --statsbomb 43:106 --fixtures tests/fixtures

# real data: 2022 World Cup
# datos reales: Mundial 2022
run:
	pitch run --statsbomb 43:106

maintain:
	pitch maintain

# rebuild README images from gold
# regenera las imágenes del README desde gold
charts:
	python scripts/render_readme_assets.py --lake lake --out docs/img

mcp:
	pitch mcp

clean:
	rm -rf lake lake-demo .pytest_cache .ruff_cache
