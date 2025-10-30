# 🚀 Quick Start Guide

Get up and running with the Apple Services Analytics Lab in under 5 minutes!

## Step 1: Prerequisites Check

```bash
# Check Docker is installed
docker --version
# Should show: Docker version 20.x or higher

# Check Docker Compose is installed
docker-compose --version
# Should show: Docker Compose version 2.x or higher

# Check you have enough resources
docker info | grep -E 'CPUs|Total Memory'
# Recommended: 4+ CPUs, 8GB+ RAM
```

## Step 2: Clone and Setup

```bash
# Clone the repository
git clone https://github.com/zeecares/Data-streaming.git
cd Data-streaming

# Run initial setup
make setup

# This will:
# - Create Docker networks
# - Install Python dependencies
# - Verify configuration
```

## Step 3: Start Services

```bash
# Start all services (Spark, Flink, Kafka, PostgreSQL, Jupyter, Grafana)
make start

# Wait about 60 seconds for all services to initialize
# You'll see: "✅ Services starting! Waiting for health checks..."
```

## Step 4: Verify Everything Works

Open these URLs in your browser:

- **Jupyter Notebooks**: http://localhost:8888 (password: `apple-lab`)
- **Spark UI**: http://localhost:8080
- **Flink Dashboard**: http://localhost:8083
- **Grafana**: http://localhost:3000 (user: `admin`, password: `admin`)

## Step 5: Run Your First Job

```bash
# Generate sample Apple Music data
make generate-music-data

# This creates 10,000 synthetic music streaming events
# Data saved to: /tmp/apple-music-events.json
```

```bash
# Run Spark job to analyze the data
make run-spark-music-patterns

# You should see:
# 🎵 Music Listening Patterns Analysis (Spark)
# ✅ Loaded 10,000 music events
# ✅ Analysis Complete!
```

```bash
# View the results in PostgreSQL
make view-results

# You'll see tables:
# - music_listening_patterns
# - top_songs
# - peak_listening_hours
```

## Step 6: Explore Interactively

```bash
# Open Jupyter notebooks
make open-jupyter

# Start with: notebooks/01-introduction.ipynb
```

## 🎉 You're All Set!

You've successfully:
- ✅ Started a complete data processing cluster
- ✅ Generated realistic synthetic data
- ✅ Ran your first Spark job
- ✅ Stored results in PostgreSQL
- ✅ Accessed interactive notebooks

## 📚 What's Next?

1. **Follow the Learning Path**: Read `docs/learning-path/README.md`
2. **Try Project 1**: Explore `spark-projects/01-music-listening-patterns/`
3. **Experiment**: Modify the code, change parameters, break things!
4. **Compare**: Run the Flink version with `make run-flink-music-patterns`

## 🐛 Troubleshooting

### Services Won't Start

```bash
# Check Docker is running
docker ps

# If services are unhealthy, check logs
make logs-spark
make logs-kafka

# Restart everything
make restart
```

### Port Conflicts

If ports 8080, 8081, 8888, 9092, etc. are already in use:

```bash
# Stop other services using those ports
# Or modify docker-compose.yml to use different ports
```

### Out of Memory

```bash
# Increase Docker's memory allocation
# Docker Desktop → Settings → Resources → Memory → 8GB+
```

### Can't Connect to PostgreSQL

```bash
# Wait longer - PostgreSQL takes ~30 seconds to initialize
# Check if it's running:
docker ps | grep postgres

# View logs:
docker logs apple-lab-postgres
```

## 🛑 Stopping

```bash
# Stop all services (keeps data)
make stop

# Stop and remove all data (clean slate)
make clean
```

## 🆘 Need Help?

- **Troubleshooting Guide**: `docs/troubleshooting/README.md`
- **Common Commands**: `make help`
- **Architecture Overview**: `docs/comparisons/architecture-overview.md`

---

**Happy Learning!** 🎓
