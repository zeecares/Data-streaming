# 🍎 Apple Services Analytics Lab

**A comprehensive hands-on learning repository for Apache Spark and Apache Flink with realistic Apple service data processing scenarios.**

[![CI/CD](https://github.com/zeecares/Data-streaming/actions/workflows/ci.yml/badge.svg)](https://github.com/zeecares/Data-streaming/actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## 📚 What You'll Learn

This repository simulates real-world data engineering challenges faced by companies like Apple, teaching you:

- ✅ **Batch vs Stream Processing**: Understand when and why to use each approach
- ✅ **PySpark**: Master distributed batch processing with Apache Spark
- ✅ **PyFlink**: Learn real-time stream processing with Apache Flink
- ✅ **Data Pipeline Design**: Build production-ready ETL/streaming pipelines
- ✅ **State Management**: Handle stateful computations and windowing operations
- ✅ **Fault Tolerance**: Implement checkpointing and exactly-once processing
- ✅ **Distributed Tracing**: Master OpenTelemetry for observability and debugging
- ✅ **Testing & Monitoring**: Test data pipelines and monitor job performance

## 🎯 Who Is This For?

- **Beginners** learning Spark/Flink for the first time
- **Data Engineers** wanting hands-on practice with realistic scenarios
- **Students** studying distributed data processing
- **Anyone** interested in how large-scale analytics systems work

## 🚀 Quick Start (< 5 Minutes)

### Prerequisites

- Docker & Docker Compose (v2.0+)
- 8GB+ RAM available for Docker
- 10GB+ free disk space

### One-Command Setup

```bash
# Clone the repository
git clone https://github.com/zeecares/Data-streaming.git
cd Data-streaming

# Start all services (Spark, Flink, Kafka, Jupyter, Monitoring, OpenTelemetry)
make start

# Wait ~60 seconds for services to initialize, then access:
# - Jupyter Notebooks: http://localhost:8888 (password: apple-lab)
# - Spark UI: http://localhost:8080
# - Flink Dashboard: http://localhost:8081
# - Grafana Monitoring: http://localhost:3000 (admin/admin)
# - Jaeger Tracing: http://localhost:16686
```

That's it! You're ready to run your first data processing job.

### Your First Job (Music Listening Patterns)

```bash
# Generate sample Apple Music data
make generate-music-data

# Run with Spark (batch processing)
make run-spark-music-patterns

# Run with Flink (streaming)
make run-flink-music-patterns

# View results
make view-results
```

## 📊 Realistic Data Scenarios

This lab generates synthetic data simulating three Apple services:

### 1. 🎵 Apple Music Streaming Events
- User play/pause/skip events
- Song completion rates
- Playlist interactions
- 100K+ events per day simulation

### 2. 📱 App Store Analytics
- App downloads and updates
- User ratings and reviews
- In-app purchase transactions
- Search-to-conversion funnels

### 3. ☁️ iCloud Storage Metrics
- Storage usage patterns
- Photo/video uploads
- Backup events
- Cross-device sync activities

## 🔭 Observability with OpenTelemetry

**NEW!** This lab includes a complete OpenTelemetry (OTel) stack for learning distributed tracing and observability.

### What is OpenTelemetry?

OpenTelemetry is an industry-standard framework for collecting telemetry data (traces, metrics, logs) from distributed systems. Companies like Google, Microsoft, Amazon, and Datadog use it to monitor production systems.

### What You'll Learn

- **Distributed Tracing**: See how data flows through your entire pipeline (generator → Kafka → Spark/Flink → PostgreSQL)
- **Service Dependencies**: Visualize how services communicate
- **Performance Analysis**: Identify bottlenecks and optimize
- **Debugging**: Track down errors across distributed systems
- **Production Patterns**: Learn vendor-neutral observability

### Included Components

1. **Jaeger** - Distributed tracing UI (http://localhost:16686)
   - Perfect for beginners
   - Beautiful trace visualization
   - Service dependency graphs

2. **OpenTelemetry Collector** - Central telemetry hub
   - Receives traces from all services
   - Processes and routes to backends
   - Production-ready configuration

3. **Grafana Tempo** - Scalable trace storage
   - Native Grafana integration
   - Trace-to-metrics correlation
   - Production-grade architecture

### Why This Matters

In production, you'll need to:
- Debug issues across 100+ microservices
- Understand where latency comes from
- Monitor SLAs and SLOs
- Investigate production incidents

**This lab teaches you these skills with realistic examples!**

📚 **Complete Guide**: [OpenTelemetry Integration Plan](docs/observability/OTEL_INTEGRATION_PLAN.md)

## 🎓 Learning Path

We've designed **6 progressive projects**, each implemented in both **PySpark** and **PyFlink**:

### Beginner Level

#### 1. Music Listening Patterns
**Problem**: Analyze daily listening hours and identify top songs
**Learn**: Basic transformations, aggregations, and ETL concepts
**Time**: 1-2 hours

#### 2. App Download Trends
**Problem**: Build an ETL pipeline for app download analytics
**Learn**: Data cleaning, schema definition, batch processing
**Time**: 1-2 hours

### Intermediate Level

#### 3. Real-Time Recommendation Signals
**Problem**: Generate user preferences from streaming music events
**Learn**: Windowed aggregations, stateful processing, stream joins
**Time**: 2-3 hours

#### 4. Subscription Health Monitoring
**Problem**: Detect users at risk of churning
**Learn**: Event time processing, complex aggregations, alerting
**Time**: 2-3 hours

### Advanced Level

#### 5. Complex Event Processing
**Problem**: Identify "power users" across multiple services
**Learn**: Multi-stream joins, advanced state management, late data handling
**Time**: 3-4 hours

#### 6. Real-Time Fraud Detection
**Problem**: Detect suspicious in-app purchase patterns
**Learn**: Pattern matching, ML integration, anomaly detection
**Time**: 3-4 hours

📖 **Start here**: [Detailed Learning Path](docs/learning-path/README.md)

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      Data Generators                         │
│     (Apple Music │ App Store │ iCloud Simulators)           │
└─────────────────┬───────────────────────────────────────────┘
                  │ (instrumented with OpenTelemetry)
                  ▼
         ┌────────────────┐
         │  Apache Kafka  │  ← Message Queue (+ Trace Context)
         └────────┬───────┘
                  │
        ┌─────────┴─────────┐
        ▼                   ▼
┌───────────────┐   ┌───────────────┐
│ Apache Spark  │   │ Apache Flink  │
│   (Batch +    │   │  (Streaming)  │  ← Instrumented Jobs
│   Streaming)  │   │               │
└───────┬───────┘   └───────┬───────┘
        │                   │
        │   ┌───────────────┴────────────────┐
        │   │                                │
        ▼   ▼                                ▼
   ┌─────────────┐                  ┌────────────────┐
   │ PostgreSQL  │                  │ OpenTelemetry  │
   │  (Results)  │                  │   Collector    │
   └──────┬──────┘                  └────────┬───────┘
          │                                  │
          │         ┌────────────────────────┼─────────┐
          │         │                        │         │
          │         ▼                        ▼         ▼
          │    ┌─────────┐            ┌─────────┐ ┌──────┐
          │    │ Jaeger  │            │  Tempo  │ │Prome-│
          │    │(Traces) │            │(Traces) │ │theus │
          │    └────┬────┘            └────┬────┘ └──┬───┘
          │         │                      │         │
          │         └──────────┬───────────┴─────────┘
          │                    ▼
          │           ┌────────────────┐
          └──────────→│    Grafana     │  ← Unified Observability
                      │ (Metrics +     │
                      │  Traces + Logs)│
                      └────────────────┘
```

## 📁 Repository Structure

```
apple-services-analytics-lab/
├── docker/                     # Docker configurations for all services
│   ├── spark/                  # Spark cluster setup
│   ├── flink/                  # Flink cluster setup
│   ├── kafka/                  # Kafka + Zookeeper
│   ├── postgres/               # PostgreSQL for results
│   ├── jupyter/                # Jupyter notebook server
│   ├── monitoring/             # Grafana + Prometheus
│   └── observability/          # OpenTelemetry (Jaeger, Tempo, Collector)
│
├── data-generators/            # Synthetic data generators
│   ├── apple-music/            # Music streaming event generator
│   ├── app-store/              # App Store analytics generator
│   └── icloud/                 # iCloud metrics generator
│
├── spark-projects/             # PySpark implementations
│   ├── 01-music-listening-patterns/
│   ├── 02-app-download-trends/
│   ├── 03-realtime-recommendations/
│   ├── 04-subscription-health/
│   ├── 05-complex-event-processing/
│   └── 06-fraud-detection/
│
├── flink-projects/             # PyFlink implementations
│   ├── 01-music-listening-patterns/
│   ├── 02-app-download-trends/
│   ├── 03-realtime-recommendations/
│   ├── 04-subscription-health/
│   ├── 05-complex-event-processing/
│   └── 06-fraud-detection/
│
├── shared/                     # Common code and utilities
│   ├── schemas/                # Data schemas (Avro, JSON)
│   ├── utils/                  # Helper functions
│   ├── observability/          # OpenTelemetry instrumentation
│   └── config/                 # Configuration files
│
├── tests/                      # Test suites
│   ├── unit/                   # Unit tests
│   └── integration/            # Integration tests
│
├── notebooks/                  # Jupyter notebooks for learning
│   ├── 01-introduction.ipynb
│   ├── 02-spark-basics.ipynb
│   ├── 03-flink-basics.ipynb
│   └── ...
│
├── docs/                       # Learning materials
│   ├── learning-path/          # Step-by-step guides
│   ├── comparisons/            # Spark vs Flink comparisons
│   └── troubleshooting/        # Common issues and solutions
│
├── .github/workflows/          # CI/CD pipelines
│   └── ci.yml
│
├── docker-compose.yml          # One-command service orchestration
├── Makefile                    # Common commands
├── requirements.txt            # Python dependencies
└── README.md                   # This file
```

## 🛠️ Common Commands

```bash
# Setup and start
make setup              # Initial setup (create volumes, networks)
make start              # Start all services
make stop               # Stop all services
make restart            # Restart all services
make clean              # Clean up (removes volumes and data)

# Data generation
make generate-music-data        # Generate Apple Music events
make generate-appstore-data     # Generate App Store events
make generate-icloud-data       # Generate iCloud events
make generate-all-data          # Generate all sample data

# Run Spark jobs
make run-spark-music-patterns
make run-spark-app-trends
make run-spark-recommendations
# ... (see Makefile for all commands)

# Run Flink jobs
make run-flink-music-patterns
make run-flink-app-trends
make run-flink-recommendations
# ... (see Makefile for all commands)

# Testing
make test               # Run all tests
make test-unit          # Run unit tests only
make test-integration   # Run integration tests only
make lint               # Run code linting

# Monitoring
make logs-spark         # View Spark logs
make logs-flink         # View Flink logs
make logs-kafka         # View Kafka logs
make open-grafana       # Open Grafana in browser
make open-spark-ui      # Open Spark UI in browser
make open-flink-ui      # Open Flink UI in browser

# Observability (OpenTelemetry)
make open-jaeger        # Open Jaeger UI for distributed tracing
make open-otel          # Open OTel Collector debug page
make logs-jaeger        # View Jaeger logs
make logs-tempo         # View Tempo logs
make logs-otel          # View OTel Collector logs
```

## 🔍 Spark vs Flink: When to Use Which?

Each project includes both Spark and Flink implementations. Here's a quick guide:

| Use Case | Spark | Flink | Why? |
|----------|-------|-------|------|
| Batch ETL (historical data) | ✅ Best | ⚠️ Possible | Spark excels at batch processing |
| Real-time streaming (< 1 sec latency) | ⚠️ Possible | ✅ Best | Flink designed for true streaming |
| Machine Learning pipelines | ✅ Best | ⚠️ Limited | Spark has MLlib integration |
| Complex event processing (CEP) | ⚠️ Limited | ✅ Best | Flink has built-in CEP library |
| SQL analytics on data lakes | ✅ Best | ⚠️ Possible | Spark SQL is mature |
| Stateful stream processing | ⚠️ Possible | ✅ Best | Flink has robust state management |

📖 **Deep dive**: [Spark vs Flink Comparison Guide](docs/comparisons/spark-vs-flink.md)

## 📝 Project Evolution Approach

Each project shows **incremental development** from basic to production-ready:

**Version 1**: Basic implementation
- Core logic only
- No error handling
- In-memory processing

**Version 2**: Add fault tolerance
- Checkpointing enabled
- Error handling
- Retry logic

**Version 3**: Add monitoring
- Metrics collection
- Logging
- Performance tracking

**Version 4**: Production optimization
- Tuned parallelism
- Resource management
- Cost optimization

This teaches you **how to evolve** code in real-world scenarios.

## 🧪 Testing

All projects include comprehensive tests:

```bash
# Run all tests
make test

# Run specific project tests
pytest tests/unit/spark_projects/test_music_patterns.py
pytest tests/integration/flink_projects/test_recommendations.py

# Run with coverage report
make test-coverage
```

## 📊 Monitoring & Observability

### Traditional Monitoring

- **Grafana**: http://localhost:3000 (admin/admin)
  - Spark job metrics
  - Flink job metrics
  - Kafka throughput
  - System resources
  - **NEW**: Trace visualization (Tempo & Jaeger datasources)

- **Spark UI**: http://localhost:8080
  - Job execution details
  - DAG visualization
  - Executor metrics

- **Flink Dashboard**: http://localhost:8083
  - Running jobs
  - Checkpoints
  - Backpressure monitoring

- **Prometheus**: http://localhost:9090
  - Raw metrics exploration
  - Query metrics directly

### Distributed Tracing (OpenTelemetry)

- **Jaeger UI**: http://localhost:16686
  - Visualize distributed traces
  - Service dependency graphs
  - Trace timeline and span details
  - Perfect for learning tracing concepts

- **OpenTelemetry Collector**:
  - Health check: http://localhost:13133
  - Debug UI: http://localhost:55679/debug/tracez
  - Metrics: http://localhost:8888/metrics
  - Central telemetry hub

- **Grafana Tempo**: Integrated with Grafana
  - Access via Grafana → Explore → Tempo
  - Native trace storage
  - Trace-to-metrics correlation
  - Service graphs

**Learn More**: See [OpenTelemetry Integration Plan](docs/observability/OTEL_INTEGRATION_PLAN.md)

## 🐛 Troubleshooting

Encountering issues? Check our [Troubleshooting Guide](docs/troubleshooting/README.md).

**Common Issues**:

- Docker services not starting → Increase Docker memory to 8GB+ (13 services running)
- Kafka connection errors → Wait 60s for Kafka to initialize
- Spark/Flink job failures → Check logs with `make logs-spark` or `make logs-flink`
- Port conflicts → Check if these ports are available:
  - **Core Services**: 8080-8083 (Spark, Flink), 9092 (Kafka), 5432 (PostgreSQL), 8888 (Jupyter)
  - **Monitoring**: 3000 (Grafana), 9090 (Prometheus)
  - **Observability**: 16686 (Jaeger), 4317-4318 (OTLP), 3200 (Tempo), 13133 (OTel health)
- OTel Collector not starting → Check `make logs-otel` for configuration errors
- No traces appearing → Verify OTel Collector is healthy: `curl http://localhost:13133`

## 🤝 Contributing

This is a learning repository! Contributions welcome:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/new-scenario`)
3. Add your scenario/improvement
4. Write tests
5. Submit a pull request

## 📄 License

MIT License - see [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- Apache Spark and Apache Flink communities
- OpenTelemetry project and CNCF
- Jaeger and Grafana Tempo teams
- All the learners who provided feedback to improve this lab

## 📬 Questions or Feedback?

- Open an issue on GitHub
- Check existing discussions
- Review the [Learning Path](docs/learning-path/README.md) for guidance

---

**Ready to start learning?** 🚀

```bash
make start
# Then open http://localhost:8888 for interactive notebooks
```

**Happy Data Processing!** 📊
