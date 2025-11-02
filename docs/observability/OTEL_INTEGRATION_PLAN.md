# 🔭 OpenTelemetry Integration Plan

## 🎯 Learning Objectives

By adding OpenTelemetry (OTel) to the Apple Services Analytics Lab, learners will gain:

### **Core Observability Concepts**
- ✅ Understanding the three pillars: **Traces**, **Metrics**, **Logs**
- ✅ Distributed tracing fundamentals
- ✅ Context propagation across services
- ✅ Sampling strategies and their trade-offs
- ✅ Correlation between traces, metrics, and logs

### **OpenTelemetry Fundamentals**
- ✅ OTel architecture (SDKs, Collector, Exporters)
- ✅ Automatic vs manual instrumentation
- ✅ Semantic conventions and attributes
- ✅ Resource detection and labeling
- ✅ Span lifecycle and context management

### **Practical Implementation**
- ✅ Instrumenting Python applications
- ✅ Tracing data pipelines (Spark, Flink, Kafka)
- ✅ Custom metrics creation
- ✅ Exporting to multiple backends (Jaeger, Prometheus, Grafana)
- ✅ Performance impact analysis

### **Production Skills**
- ✅ Debugging distributed systems with traces
- ✅ Performance optimization using telemetry
- ✅ SLO/SLI monitoring
- ✅ Incident investigation workflows
- ✅ Cost-effective observability strategies

---

## 🏗️ Architecture Overview

### **Before (Current State)**
```
Data Generators → Kafka → Spark/Flink → PostgreSQL
                              ↓
                        Prometheus ← Grafana
```

### **After (With OpenTelemetry)**
```
                    ┌─────────────────────────────────┐
                    │   OpenTelemetry Collector       │
                    │  (Receives, Processes, Exports) │
                    └────────┬───────────┬────────────┘
                             │           │
        ┌────────────────────┴──┐    ┌───┴──────────────┐
        │                       │    │                  │
    ┌───▼────┐          ┌──────▼──┐ │  ┌──────────┐    │
    │ Jaeger │          │ Tempo   │ │  │Prometheus│    │
    │(Traces)│          │(Traces) │ │  │(Metrics) │    │
    └───┬────┘          └─────┬───┘ │  └────┬─────┘    │
        │                     │     │       │          │
        └──────────┬──────────┴─────┴───────┴──────────┘
                   │
              ┌────▼─────┐
              │ Grafana  │
              │(Unified) │
              └──────────┘

Instrumented Components:
├── Data Generators (traces + metrics)
├── Kafka Producers/Consumers (auto-instrumentation)
├── Spark Jobs (custom spans + metrics)
├── Flink Jobs (custom spans + metrics)
├── PostgreSQL (auto-instrumentation)
└── Custom Business Logic (manual instrumentation)
```

---

## 📦 Components to Add

### 1. **OpenTelemetry Collector**
**Purpose**: Central hub for receiving, processing, and exporting telemetry

**Configuration**:
- **Receivers**: OTLP (gRPC & HTTP), Prometheus
- **Processors**: Batch, Resource Detection, Sampling
- **Exporters**: Jaeger, Tempo, Prometheus, Logging

**Why Important**: Decouples instrumentation from backends, enables flexible routing

### 2. **Jaeger**
**Purpose**: Distributed tracing UI and storage

**Features**:
- Trace visualization
- Service dependency graphs
- Latency analysis
- Root cause analysis

**Why We Use It**: Industry-standard, beginner-friendly UI, excellent for learning

### 3. **Grafana Tempo**
**Purpose**: Scalable trace storage integrated with Grafana

**Features**:
- Object storage backend (S3-compatible)
- Native Grafana integration
- Trace-to-metrics correlation
- Cost-effective at scale

**Why We Use It**: Seamless Grafana integration, production-ready patterns

### 4. **Updated Grafana**
**Additions**:
- Tempo datasource (traces)
- Jaeger datasource (traces)
- Pre-built dashboards with trace correlation
- Exemplars linking metrics to traces

---

## 🔧 Implementation Phases

### **Phase 1: Infrastructure Setup** ⏱️ 2-3 hours

**Tasks**:
1. Add Jaeger to docker-compose.yml
2. Add OpenTelemetry Collector to docker-compose.yml
3. Add Tempo to docker-compose.yml
4. Configure OTel Collector (receivers, processors, exporters)
5. Update Grafana with new datasources
6. Verify all services start and communicate

**Deliverables**:
- Updated docker-compose.yml
- otel-collector-config.yaml
- Grafana datasource configurations
- Health check scripts

**Validation**:
```bash
make start
# Verify:
# - Jaeger UI: http://localhost:16686
# - OTel Collector: http://localhost:8888 (metrics)
# - Grafana: Tempo datasource connected
```

---

### **Phase 2: SDK Integration** ⏱️ 3-4 hours

**Tasks**:
1. Add OTel Python packages to requirements.txt:
   - `opentelemetry-api`
   - `opentelemetry-sdk`
   - `opentelemetry-instrumentation`
   - `opentelemetry-exporter-otlp`
   - Auto-instrumentation packages (kafka, psycopg2, requests)

2. Create shared OTel utilities (`shared/observability/`):
   - Tracer provider setup
   - Meter provider setup
   - Context propagation helpers
   - Custom span decorators
   - Metric recording utilities

3. Create configuration management:
   - Service name detection
   - Environment-based config
   - Sampling configuration
   - Export endpoint management

**Deliverables**:
- `shared/observability/tracing.py`
- `shared/observability/metrics.py`
- `shared/observability/config.py`
- `shared/observability/__init__.py`

**Code Example**:
```python
from shared.observability import get_tracer, record_metric

tracer = get_tracer(__name__)

@tracer.start_as_current_span("process_event")
def process_event(event):
    record_metric("events_processed", 1, {"event_type": event.type})
    # ... processing logic
```

---

### **Phase 3: Instrument Data Generators** ⏱️ 2-3 hours

**What to Trace**:
1. **Event Generation Lifecycle**:
   - Span: `generate_event` (per event)
   - Span: `validate_event`
   - Span: `send_to_kafka`

2. **Batch Operations**:
   - Span: `generate_batch` (parent)
   - Child spans for chunks

3. **Kafka Operations** (auto-instrumentation):
   - Producer send operations
   - Serialization time

**Metrics to Collect**:
- `events_generated_total` (counter)
- `generation_duration_seconds` (histogram)
- `kafka_send_duration_seconds` (histogram)
- `validation_failures_total` (counter)

**Context Propagation**:
- Inject trace context into Kafka message headers
- Enable end-to-end tracing from generation → processing → storage

**Example**:
```python
# In generator.py
from shared.observability import get_tracer, record_metric

tracer = get_tracer("apple-music-generator")

with tracer.start_as_current_span("generate_music_event") as span:
    event = generate_music_event(user_pool_size)
    span.set_attribute("user_id", event["user_id"])
    span.set_attribute("event_type", event["event_type"])

    record_metric("events_generated", 1, {
        "service": "apple-music",
        "event_type": event["event_type"]
    })
```

---

### **Phase 4: Instrument Spark Jobs** ⏱️ 3-4 hours

**Challenges**:
- Spark runs in distributed mode across executors
- Need to propagate context across RDD/DataFrame operations
- Balance between observability and performance overhead

**Approach**:

1. **High-Level Tracing** (Job-level):
   - Span: `spark_job_execution` (entire job)
   - Span: `read_data_source`
   - Span: `transformation_step_1`, `transformation_step_2`, etc.
   - Span: `write_to_sink`

2. **DataFrame Operation Tracing**:
   - Wrap key transformations in spans
   - Record row counts as span attributes
   - Capture DataFrame lineage

3. **Custom Metrics**:
   - `spark_job_duration_seconds`
   - `spark_records_processed_total`
   - `spark_stage_duration_seconds`

**Example Instrumentation**:
```python
# In spark-projects/01-music-listening-patterns/main.py
from shared.observability import get_tracer, record_metric

tracer = get_tracer("spark-music-patterns")

with tracer.start_as_current_span("spark_music_patterns_job"):

    with tracer.start_as_current_span("read_json_data") as span:
        df = spark.read.json(data_path)
        count = df.count()
        span.set_attribute("records_read", count)
        record_metric("records_read", count)

    with tracer.start_as_current_span("calculate_user_patterns") as span:
        user_patterns = df_with_metrics.groupBy("user_id", "date").agg(...)
        result_count = user_patterns.count()
        span.set_attribute("patterns_calculated", result_count)

    with tracer.start_as_current_span("write_to_postgres") as span:
        user_patterns.write.jdbc(...)
        span.set_attribute("table", "music_listening_patterns")
```

---

### **Phase 5: Instrument Flink Jobs** ⏱️ 3-4 hours

**Approach**:

1. **Stream-Level Tracing**:
   - Span: `flink_streaming_job` (long-running)
   - Per-event spans with sampling
   - Window operation spans

2. **Custom Metrics**:
   - `flink_events_processed_total`
   - `flink_processing_latency_seconds`
   - `flink_checkpoint_duration_seconds`

3. **Context Propagation**:
   - Extract trace context from Kafka headers
   - Propagate through transformations
   - Inject into output (PostgreSQL, Kafka)

---

### **Phase 6: New Learning Projects** ⏱️ 6-8 hours

#### **Project 7: Observability Fundamentals** (Beginner)

**Learning Objectives**:
- Understand traces, spans, and context
- Create your first instrumented application
- Visualize traces in Jaeger
- Correlate logs with traces

**Tasks**:
1. Create a simple multi-step data pipeline
2. Add manual instrumentation
3. Generate traces and view in Jaeger
4. Add custom attributes and events
5. Implement error tracking with spans

**Files**:
- `observability-projects/01-fundamentals/README.md`
- `observability-projects/01-fundamentals/simple_pipeline.py`
- `observability-projects/01-fundamentals/exercises.md`

---

#### **Project 8: End-to-End Distributed Tracing** (Intermediate)

**Learning Objectives**:
- Trace data flow across multiple services
- Context propagation patterns
- Analyzing distributed traces
- Performance bottleneck identification

**Scenario**:
Track a single music event from:
1. Generator (produces to Kafka)
2. Kafka (message transport)
3. Flink (stream processing)
4. PostgreSQL (storage)
5. Grafana (visualization)

**Tasks**:
1. Instrument the entire pipeline
2. Propagate trace context through Kafka
3. Create service dependency graph
4. Analyze end-to-end latency
5. Identify bottlenecks

---

#### **Project 9: Custom Metrics and SLOs** (Advanced)

**Learning Objectives**:
- Create business-specific metrics
- Define SLIs and SLOs
- Build alerting rules
- Performance optimization using telemetry

**Tasks**:
1. Define SLIs (e.g., 95th percentile latency < 100ms)
2. Implement custom metrics
3. Create Grafana dashboards with SLO tracking
4. Set up alerting
5. Use metrics to optimize pipeline

---

### **Phase 7: Documentation** ⏱️ 4-5 hours

**Documents to Create**:

1. **OpenTelemetry Learning Path** (`docs/observability/learning-path.md`)
   - Week-by-week curriculum
   - Prerequisites
   - Hands-on exercises
   - Best practices

2. **Instrumentation Guide** (`docs/observability/instrumentation-guide.md`)
   - When to use auto vs manual instrumentation
   - Span naming conventions
   - Attribute best practices
   - Sampling strategies

3. **Troubleshooting with Traces** (`docs/observability/troubleshooting.md`)
   - Common trace patterns
   - Debugging workflows
   - Performance analysis
   - Error investigation

4. **Production Readiness** (`docs/observability/production.md`)
   - Security considerations
   - Cost optimization
   - Sampling in production
   - Data retention policies

---

## 📊 Success Metrics

After implementation, users should be able to:

### **Beginner Level**
- [ ] Explain what a trace is
- [ ] Add basic instrumentation to Python code
- [ ] View traces in Jaeger UI
- [ ] Understand span hierarchy
- [ ] Add custom attributes

### **Intermediate Level**
- [ ] Propagate context across services
- [ ] Instrument Kafka producers/consumers
- [ ] Create custom metrics
- [ ] Analyze distributed traces
- [ ] Identify performance bottlenecks

### **Advanced Level**
- [ ] Design observability strategy for new systems
- [ ] Implement sampling strategies
- [ ] Correlate traces, metrics, and logs
- [ ] Define and monitor SLOs
- [ ] Optimize instrumentation overhead

---

## 🎓 Enhanced Learning Path

### **Updated 10-Week Curriculum**

**Weeks 1-8**: Original Spark/Flink projects (unchanged)

**Week 9: Observability Fundamentals**
- Day 1-2: OTel concepts and architecture
- Day 3-4: Project 7 (Observability Fundamentals)
- Day 5: Instrument existing projects with traces

**Week 10: Advanced Observability**
- Day 1-3: Project 8 (End-to-End Tracing)
- Day 4-5: Project 9 (Custom Metrics & SLOs)
- Weekend: Build custom observability dashboard

---

## 🔗 Technology Stack (Updated)

**New Additions**:
- **OpenTelemetry Collector** 0.91+
- **Jaeger** 1.52+
- **Grafana Tempo** 2.3+
- **Python OTel SDK** 1.21+
- Auto-instrumentation libraries (Kafka, PostgreSQL, etc.)

**Integration Points**:
- Grafana ↔ Tempo (native datasource)
- Grafana ↔ Jaeger (datasource)
- Prometheus ↔ OTel Collector (metrics export)
- All services → OTel Collector → Multiple backends

---

## 💡 Key Learning Outcomes

**What Makes This Special**:

1. **Real-World Context**: Observe actual data pipelines, not toy examples
2. **End-to-End**: See traces flow through entire system
3. **Multiple Backends**: Learn Jaeger AND Tempo (different use cases)
4. **Production Patterns**: Sampling, batching, resource detection
5. **Cost Awareness**: Understand observability costs and trade-offs
6. **Integration**: See how OTel works with existing tools (Prometheus, Grafana)

**Career Relevance**:
- Companies using OTel: Google Cloud, AWS, Azure, Datadog, New Relic
- Skill demand: Observability engineers are highly sought after
- Transferable knowledge: OTel is vendor-neutral, works everywhere

---

## 📈 Implementation Timeline

| Phase | Duration | Priority |
|-------|----------|----------|
| Phase 1: Infrastructure | 2-3 hours | High |
| Phase 2: SDK Integration | 3-4 hours | High |
| Phase 3: Data Generators | 2-3 hours | High |
| Phase 4: Spark Jobs | 3-4 hours | Medium |
| Phase 5: Flink Jobs | 3-4 hours | Medium |
| Phase 6: New Projects | 6-8 hours | Medium |
| Phase 7: Documentation | 4-5 hours | High |
| **Total** | **23-31 hours** | - |

---

## 🚀 Next Steps

1. Review and approve this plan
2. Begin Phase 1: Infrastructure setup
3. Iteratively implement and test each phase
4. Create learning materials alongside code
5. Validate with end-to-end trace examples

**Let's build world-class observability into this learning lab!** 🔭
