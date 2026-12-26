PYTHON ?= python

.PHONY: generate run test views all clean

generate:
	$(PYTHON) -m src.generate_data

run:
	$(PYTHON) -m src.cli run

views:
	$(PYTHON) -m src.cli views

test:
	pytest

all: generate run test

clean:
	rm -f data/warehouse.duckdb
	rm -rf reports/*.json reports/*.md reports/*.png

