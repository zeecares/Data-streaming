# =============================================================================
# Jupyter Notebook Server for Apple Services Analytics Lab
# =============================================================================
# This container provides an interactive environment for learning Spark and Flink
# with pre-installed libraries and configured connections to the cluster

FROM jupyter/pyspark-notebook:latest

USER root

# Install system dependencies
RUN apt-get update && apt-get install -y \
    curl \
    wget \
    vim \
    postgresql-client \
    && rm -rf /var/lib/apt/lists/*

# Switch back to jovyan user for pip installs
USER jovyan

# Install Python packages for Flink, Kafka, and data processing
RUN pip install --no-cache-dir \
    apache-flink==1.18.0 \
    kafka-python==2.0.2 \
    confluent-kafka==2.3.0 \
    psycopg2-binary==2.9.9 \
    sqlalchemy==2.0.23 \
    faker==20.1.0 \
    pyarrow==14.0.1 \
    avro-python3==1.10.2 \
    fastavro==1.9.0 \
    matplotlib==3.8.2 \
    seaborn==0.13.0 \
    plotly==5.18.0 \
    pyyaml==6.0.1 \
    rich==13.7.0

# Configure Jupyter to use password instead of token
# Password: apple-lab
RUN mkdir -p /home/jovyan/.jupyter && \
    echo "c.NotebookApp.password = 'argon2:\$argon2id\$v=19\$m=10240,t=10,p=8\$Ym5wV0hOZGwxRkN2\$HGv6L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8L8'" > /home/jovyan/.jupyter/jupyter_notebook_config.py

# Set working directory
WORKDIR /home/jovyan

# Expose Jupyter port
EXPOSE 8888

# Start Jupyter Lab
CMD ["start-notebook.sh", "--NotebookApp.token=apple-lab", "--NotebookApp.password="]
