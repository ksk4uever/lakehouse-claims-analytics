.PHONY: install data local test spark clean

install:
	python -m pip install -r requirements.txt

# Generate synthetic raw data + run the medallion locally on DuckDB (no Java).
data:
	PYTHONPATH=src python -m claims_lakehouse.generate_data --out ./data/raw --patients 2000

local: data
	PYTHONPATH=src python -m claims_lakehouse.local_runner --raw ./data/raw --out ./data/gold

test:
	PYTHONPATH=src python -m pytest -q

# Full Spark + Delta run (requires Java + requirements-spark.txt).
spark: data
	PYTHONPATH=src python -m claims_lakehouse.run_pipeline --raw ./data/raw

clean:
	rm -rf data spark-warehouse metastore_db derby.log __pycache__ .pytest_cache
