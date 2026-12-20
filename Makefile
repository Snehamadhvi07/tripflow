PY ?= python3
DATA := data

.PHONY: test demo report clean

test:
	$(PY) -m pytest -q

# Generate a week of messy files, run the pipeline twice (the second run is a no-op), show the report.
demo: clean
	$(PY) -m tripflow generate --out $(DATA)/landing --days 7 --drift-day 3
	$(PY) -m tripflow run --landing $(DATA)/landing --db $(DATA)/warehouse.db
	@echo "\n-- running again: nothing new, nothing changes"
	$(PY) -m tripflow run --landing $(DATA)/landing --db $(DATA)/warehouse.db
	@echo
	$(PY) -m tripflow report --db $(DATA)/warehouse.db

report:
	$(PY) -m tripflow report --db $(DATA)/warehouse.db

clean:
	rm -rf $(DATA)
