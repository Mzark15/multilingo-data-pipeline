.PHONY: up down status install produce consume demo consume-ray demo-ray generate-data spark-dry spark demo-m3 lineage topics lag clean

up:
	docker compose up -d
	@docker wait multilingo-kafka-init multilingo-minio-init 2>/dev/null || true
	@echo ''
	@echo '  Kafka UI    → http://localhost:8080'
	@echo '  MinIO UI    → http://localhost:9001  (minioadmin / minioadmin)'
	@echo '  Marquez UI  → http://localhost:3000'
	@echo '  Marquez API → http://localhost:5000'
	@echo ''
	@echo '  Ready.'

down:
	docker compose down -v

status:
	docker compose ps

install:
	pip3 install -r requirements.txt

produce:
	python3 crawl_producer.py

consume:
	python3 ingest_consumer.py

demo: produce consume

consume-ray:
	python3 ingest_consumer.py --ray

demo-ray: produce consume-ray

generate-data:
	@echo 'Generating 50 sample docs...'
	python3 scripts/generate_sample_data.py

spark-dry:
	@echo 'PySpark ETL dry run...'
	python3 spark/batch_etl.py --local --dry-run

spark:
	@echo 'PySpark ETL running...'
	python3 spark/batch_etl.py --local

demo-m3: generate-data demo-ray spark

lineage:
	@echo 'Emitting pipeline lineage to Marquez...'
	python3 governance/emit_pipeline_lineage.py

topics:
	docker exec multilingo-kafka kafka-topics --list --bootstrap-server localhost:9092

lag:
	docker exec multilingo-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group multilingo-ingest-v1 --describe

clean:
	docker compose down -v --remove-orphans
	rm -rf ~/Desktop/data/output/
