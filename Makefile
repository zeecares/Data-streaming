.PHONY: help setup start stop restart clean \
        generate-music-data generate-appstore-data generate-icloud-data generate-all-data \
        run-spark-music-patterns run-spark-app-trends run-spark-recommendations \
        run-spark-subscription-health run-spark-complex-events run-spark-fraud-detection \
        run-flink-music-patterns run-flink-app-trends run-flink-recommendations \
        run-flink-subscription-health run-flink-complex-events run-flink-fraud-detection \
        test test-unit test-integration test-coverage lint \
        logs-spark logs-flink logs-kafka \
        open-grafana open-spark-ui open-flink-ui open-jupyter \
        view-results create-topics

# Default target - show help
help:
	@echo "=========================================="
	@echo "🍎 Apple Services Analytics Lab"
	@echo "=========================================="
	@echo ""
	@echo "Available commands:"
	@echo ""
	@echo "Setup & Control:"
	@echo "  make setup              - Initial setup (create volumes, install dependencies)"
	@echo "  make start              - Start all services (Spark, Flink, Kafka, etc.)"
	@echo "  make stop               - Stop all services"
	@echo "  make restart            - Restart all services"
	@echo "  make clean              - Clean up (removes volumes and data)"
	@echo ""
	@echo "Data Generation:"
	@echo "  make generate-music-data      - Generate Apple Music sample data"
	@echo "  make generate-appstore-data   - Generate App Store sample data"
	@echo "  make generate-icloud-data     - Generate iCloud sample data"
	@echo "  make generate-all-data        - Generate all sample data"
	@echo ""
	@echo "Run Spark Jobs:"
	@echo "  make run-spark-music-patterns        - Run Music Listening Patterns (Spark)"
	@echo "  make run-spark-app-trends            - Run App Download Trends (Spark)"
	@echo "  make run-spark-recommendations       - Run Real-Time Recommendations (Spark)"
	@echo "  make run-spark-subscription-health   - Run Subscription Health (Spark)"
	@echo "  make run-spark-complex-events        - Run Complex Event Processing (Spark)"
	@echo "  make run-spark-fraud-detection       - Run Fraud Detection (Spark)"
	@echo ""
	@echo "Run Flink Jobs:"
	@echo "  make run-flink-music-patterns        - Run Music Listening Patterns (Flink)"
	@echo "  make run-flink-app-trends            - Run App Download Trends (Flink)"
	@echo "  make run-flink-recommendations       - Run Real-Time Recommendations (Flink)"
	@echo "  make run-flink-subscription-health   - Run Subscription Health (Flink)"
	@echo "  make run-flink-complex-events        - Run Complex Event Processing (Flink)"
	@echo "  make run-flink-fraud-detection       - Run Fraud Detection (Flink)"
	@echo ""
	@echo "Testing & Quality:"
	@echo "  make test               - Run all tests"
	@echo "  make test-unit          - Run unit tests only"
	@echo "  make test-integration   - Run integration tests only"
	@echo "  make test-coverage      - Run tests with coverage report"
	@echo "  make lint               - Run code linting (black, flake8)"
	@echo ""
	@echo "Monitoring & Debugging:"
	@echo "  make logs-spark         - View Spark logs"
	@echo "  make logs-flink         - View Flink logs"
	@echo "  make logs-kafka         - View Kafka logs"
	@echo "  make open-grafana       - Open Grafana dashboard in browser"
	@echo "  make open-spark-ui      - Open Spark UI in browser"
	@echo "  make open-flink-ui      - Open Flink dashboard in browser"
	@echo "  make open-jupyter       - Open Jupyter notebooks in browser"
	@echo "  make view-results       - View processed results in PostgreSQL"
	@echo ""
	@echo "Observability (OpenTelemetry):"
	@echo "  make open-jaeger        - Open Jaeger UI for distributed tracing"
	@echo "  make open-otel          - Open OpenTelemetry Collector debug page"
	@echo "  make logs-jaeger        - View Jaeger logs"
	@echo "  make logs-tempo         - View Tempo logs"
	@echo "  make logs-otel          - View OpenTelemetry Collector logs"
	@echo ""

# =============================================================================
# SETUP & CONTROL
# =============================================================================

setup:
	@echo "🔧 Setting up Apple Services Analytics Lab..."
	@echo "Creating Docker volumes and networks..."
	@docker network create apple-lab-network 2>/dev/null || true
	@echo "Installing Python dependencies..."
	@pip install -r requirements.txt
	@echo "✅ Setup complete! Run 'make start' to launch services."

start:
	@echo "🚀 Starting Apple Services Analytics Lab..."
	@echo "This will start: Spark, Flink, Kafka, PostgreSQL, Jupyter, Grafana, Prometheus"
	@echo "⏳ Please wait ~60 seconds for all services to initialize..."
	@docker-compose up -d
	@echo ""
	@echo "✅ Services starting! Waiting for health checks..."
	@sleep 10
	@echo ""
	@echo "📊 Access your services:"
	@echo "  - Jupyter Notebooks:  http://localhost:8888 (password: apple-lab)"
	@echo "  - Spark Master UI:    http://localhost:8080"
	@echo "  - Flink Dashboard:    http://localhost:8083"
	@echo "  - Grafana Monitoring: http://localhost:3000 (admin/admin)"
	@echo "  - Prometheus:         http://localhost:9090"
	@echo ""
	@echo "🎯 Ready to start learning! Try 'make generate-music-data' next."

stop:
	@echo "🛑 Stopping all services..."
	@docker-compose down
	@echo "✅ All services stopped."

restart: stop start

clean:
	@echo "🧹 Cleaning up Apple Services Analytics Lab..."
	@echo "⚠️  This will remove all data and volumes. Continue? [y/N] " && read ans && [ $${ans:-N} = y ]
	@docker-compose down -v
	@docker network rm apple-lab-network 2>/dev/null || true
	@echo "✅ Cleanup complete."

# =============================================================================
# DATA GENERATION
# =============================================================================

create-topics:
	@echo "📝 Creating Kafka topics..."
	@docker exec apple-lab-kafka kafka-topics --create --if-not-exists \
		--topic apple-music-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
	@docker exec apple-lab-kafka kafka-topics --create --if-not-exists \
		--topic app-store-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
	@docker exec apple-lab-kafka kafka-topics --create --if-not-exists \
		--topic icloud-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
	@echo "✅ Kafka topics created."

generate-music-data: create-topics
	@echo "🎵 Generating Apple Music sample data..."
	@python data-generators/apple-music/generator.py --events 10000
	@echo "✅ Generated 10,000 Apple Music events."

generate-appstore-data: create-topics
	@echo "📱 Generating App Store sample data..."
	@python data-generators/app-store/generator.py --events 10000
	@echo "✅ Generated 10,000 App Store events."

generate-icloud-data: create-topics
	@echo "☁️  Generating iCloud sample data..."
	@python data-generators/icloud/generator.py --events 10000
	@echo "✅ Generated 10,000 iCloud events."

generate-all-data: generate-music-data generate-appstore-data generate-icloud-data
	@echo "✅ All sample data generated!"

# =============================================================================
# RUN SPARK JOBS
# =============================================================================

run-spark-music-patterns:
	@echo "🎵 Running Music Listening Patterns (Spark)..."
	@docker exec apple-lab-spark-master spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		/opt/spark-projects/01-music-listening-patterns/main.py
	@echo "✅ Spark job completed. Check results with 'make view-results'."

run-spark-app-trends:
	@echo "📱 Running App Download Trends (Spark)..."
	@docker exec apple-lab-spark-master spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		/opt/spark-projects/02-app-download-trends/main.py
	@echo "✅ Spark job completed."

run-spark-recommendations:
	@echo "🎯 Running Real-Time Recommendations (Spark Streaming)..."
	@docker exec apple-lab-spark-master spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		/opt/spark-projects/03-realtime-recommendations/main.py
	@echo "✅ Spark Streaming job started. Check Spark UI at http://localhost:4040"

run-spark-subscription-health:
	@echo "💚 Running Subscription Health Monitoring (Spark)..."
	@docker exec apple-lab-spark-master spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		/opt/spark-projects/04-subscription-health/main.py
	@echo "✅ Spark job completed."

run-spark-complex-events:
	@echo "🔄 Running Complex Event Processing (Spark)..."
	@docker exec apple-lab-spark-master spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		/opt/spark-projects/05-complex-event-processing/main.py
	@echo "✅ Spark job completed."

run-spark-fraud-detection:
	@echo "🛡️  Running Fraud Detection (Spark)..."
	@docker exec apple-lab-spark-master spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		/opt/spark-projects/06-fraud-detection/main.py
	@echo "✅ Spark job completed."

# =============================================================================
# RUN FLINK JOBS
# =============================================================================

run-flink-music-patterns:
	@echo "🎵 Running Music Listening Patterns (Flink)..."
	@docker exec apple-lab-flink-jobmanager flink run \
		-py /opt/flink-projects/01-music-listening-patterns/main.py
	@echo "✅ Flink job submitted. Check Flink UI at http://localhost:8083"

run-flink-app-trends:
	@echo "📱 Running App Download Trends (Flink)..."
	@docker exec apple-lab-flink-jobmanager flink run \
		-py /opt/flink-projects/02-app-download-trends/main.py
	@echo "✅ Flink job submitted."

run-flink-recommendations:
	@echo "🎯 Running Real-Time Recommendations (Flink)..."
	@docker exec apple-lab-flink-jobmanager flink run \
		-py /opt/flink-projects/03-realtime-recommendations/main.py
	@echo "✅ Flink job submitted."

run-flink-subscription-health:
	@echo "💚 Running Subscription Health Monitoring (Flink)..."
	@docker exec apple-lab-flink-jobmanager flink run \
		-py /opt/flink-projects/04-subscription-health/main.py
	@echo "✅ Flink job submitted."

run-flink-complex-events:
	@echo "🔄 Running Complex Event Processing (Flink)..."
	@docker exec apple-lab-flink-jobmanager flink run \
		-py /opt/flink-projects/05-complex-event-processing/main.py
	@echo "✅ Flink job submitted."

run-flink-fraud-detection:
	@echo "🛡️  Running Fraud Detection (Flink)..."
	@docker exec apple-lab-flink-jobmanager flink run \
		-py /opt/flink-projects/06-fraud-detection/main.py
	@echo "✅ Flink job submitted."

# =============================================================================
# TESTING & QUALITY
# =============================================================================

test:
	@echo "🧪 Running all tests..."
	@pytest tests/ -v

test-unit:
	@echo "🧪 Running unit tests..."
	@pytest tests/unit/ -v

test-integration:
	@echo "🧪 Running integration tests..."
	@pytest tests/integration/ -v

test-coverage:
	@echo "🧪 Running tests with coverage..."
	@pytest tests/ --cov=spark-projects --cov=flink-projects --cov=shared --cov-report=html
	@echo "📊 Coverage report generated in htmlcov/index.html"

lint:
	@echo "🔍 Running code linting..."
	@black --check spark-projects/ flink-projects/ data-generators/ shared/ tests/
	@flake8 spark-projects/ flink-projects/ data-generators/ shared/ tests/ --max-line-length=100

# =============================================================================
# MONITORING & DEBUGGING
# =============================================================================

logs-spark:
	@echo "📋 Showing Spark Master logs (Ctrl+C to exit)..."
	@docker logs -f apple-lab-spark-master

logs-flink:
	@echo "📋 Showing Flink JobManager logs (Ctrl+C to exit)..."
	@docker logs -f apple-lab-flink-jobmanager

logs-kafka:
	@echo "📋 Showing Kafka logs (Ctrl+C to exit)..."
	@docker logs -f apple-lab-kafka

open-grafana:
	@echo "📊 Opening Grafana dashboard..."
	@open http://localhost:3000 2>/dev/null || xdg-open http://localhost:3000 2>/dev/null || echo "Visit http://localhost:3000"

open-spark-ui:
	@echo "⚡ Opening Spark UI..."
	@open http://localhost:8080 2>/dev/null || xdg-open http://localhost:8080 2>/dev/null || echo "Visit http://localhost:8080"

open-flink-ui:
	@echo "🌊 Opening Flink Dashboard..."
	@open http://localhost:8083 2>/dev/null || xdg-open http://localhost:8083 2>/dev/null || echo "Visit http://localhost:8083"

open-jupyter:
	@echo "📓 Opening Jupyter Notebooks..."
	@open http://localhost:8888 2>/dev/null || xdg-open http://localhost:8888 2>/dev/null || echo "Visit http://localhost:8888 (password: apple-lab)"

view-results:
	@echo "📊 Viewing results from PostgreSQL..."
	@docker exec -it apple-lab-postgres psql -U applelab -d analytics -c "\dt"
	@echo ""
	@echo "To query results, run:"
	@echo "  docker exec -it apple-lab-postgres psql -U applelab -d analytics"

# =============================================================================
# OBSERVABILITY (OpenTelemetry)
# =============================================================================

open-jaeger:
	@echo "🔭 Opening Jaeger UI (Distributed Tracing)..."
	@open http://localhost:16686 2>/dev/null || xdg-open http://localhost:16686 2>/dev/null || echo "Visit http://localhost:16686"

open-otel:
	@echo "🔍 Opening OpenTelemetry Collector Debug Page..."
	@open http://localhost:55679/debug/tracez 2>/dev/null || xdg-open http://localhost:55679/debug/tracez 2>/dev/null || echo "Visit http://localhost:55679/debug/tracez"

logs-jaeger:
	@echo "📋 Showing Jaeger logs (Ctrl+C to exit)..."
	@docker logs -f apple-lab-jaeger

logs-tempo:
	@echo "📋 Showing Tempo logs (Ctrl+C to exit)..."
	@docker logs -f apple-lab-tempo

logs-otel:
	@echo "📋 Showing OpenTelemetry Collector logs (Ctrl+C to exit)..."
	@docker logs -f apple-lab-otel-collector
