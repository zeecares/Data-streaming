"""
OpenTelemetry Instrumentation Utilities for Apple Services Analytics Lab

This module provides easy-to-use wrappers for adding distributed tracing
and metrics to Spark/Flink jobs and data generators.

Learning Focus:
- Understand how to instrument Python applications
- Learn about trace context propagation
- Create custom spans and metrics
- Auto-instrumentation for common libraries

Usage:
    from shared.observability import get_tracer, record_metric, init_telemetry

    # Initialize telemetry at app startup
    init_telemetry(service_name="my-spark-job")

    # Get a tracer
    tracer = get_tracer(__name__)

    # Create spans
    with tracer.start_as_current_span("my_operation") as span:
        span.set_attribute("user_id", "12345")
        # ... your code ...

    # Record metrics
    record_metric("events_processed", 1, {"event_type": "music"})
"""

from .tracing import (
    init_telemetry,
    get_tracer,
    get_current_span,
    add_span_attributes,
    add_span_event,
    set_span_status,
    trace_function,
)

from .metrics import (
    get_meter,
    record_counter,
    record_histogram,
    record_gauge,
    create_counter,
    create_histogram,
    create_gauge,
)

from .context import (
    inject_context,
    extract_context,
    propagate_context_to_kafka,
    extract_context_from_kafka,
)

from .config import (
    OTelConfig,
    get_default_config,
    configure_from_env,
)

__all__ = [
    # Tracing
    'init_telemetry',
    'get_tracer',
    'get_current_span',
    'add_span_attributes',
    'add_span_event',
    'set_span_status',
    'trace_function',
    # Metrics
    'get_meter',
    'record_counter',
    'record_histogram',
    'record_gauge',
    'create_counter',
    'create_histogram',
    'create_gauge',
    # Context Propagation
    'inject_context',
    'extract_context',
    'propagate_context_to_kafka',
    'extract_context_from_kafka',
    # Configuration
    'OTelConfig',
    'get_default_config',
    'configure_from_env',
]
