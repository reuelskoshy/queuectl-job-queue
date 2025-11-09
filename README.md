# QueueCTL - Background Job Queue System

A production-grade CLI-based background job queue system with worker processes, retry mechanisms, and Dead Letter Queue (DLQ) support.

## 🎯 What QueueCTL Does

QueueCTL is a complete job queue system that allows you to:
- **Enqueue shell commands** as background jobs
- **Run multiple workers** to process jobs concurrently
- **Automatically retry failed jobs** with exponential backoff
- **Handle permanently failed jobs** in a Dead Letter Queue
- **Persist all data** across system restarts
- **Manage everything** through a simple CLI interface

## 📦 End Result & Use Cases

### Real-World Scenarios:
- **Data Processing**: Queue batch processing jobs, image resizing, report generation
- **System Administration**: Schedule maintenance tasks, backups, cleanup operations
- **CI/CD Pipelines**: Queue build jobs, deployment tasks, test execution
- **Web Applications**: Handle background email sending, file uploads, data imports
- **Monitoring**: Queue health checks, log processing, metric collection

### What You Get:
```bash
# A complete job queue system accessible via CLI
python queuectl.py enqueue "python process_data.py batch1.csv"
python queuectl.py worker start --count 3 --daemon
python queuectl.py status
```
- **Persistent storage** - SQLite database for job persistence across restarts
- **Thread-safe operations** - Safe concurrent access with proper locking
- **Configurable settings** - Customizable retry counts, backoff rates, and timeouts
- **Graceful shutdown** - Workers finish current jobs before stopping

## 📋 Requirements

- Python 3.7 or higher
- No external dependencies (uses only Python standard library)

## 🛠️ Installation & Setup

1. **Clone or download the project:**
   ```bash
   git clone <repository-url>
   cd queuectl
   ```

2. **Make the CLI executable (optional):**
   ```bash
   chmod +x queuectl.py
   ```

3. **Verify installation:**
   ```bash
   python queuectl.py status
   ```

## 📖 Usage Examples

### Basic Job Management

```bash
# Enqueue a simple job
python queuectl.py enqueue "echo 'Hello World'"

# Enqueue with custom retry count
python queuectl.py enqueue "curl https://api.example.com" --max-retries 5

# Enqueue using JSON format
python queuectl.py enqueue '{"id":"job1","command":"sleep 2","max_retries":3}'

# Check queue status
python queuectl.py status

# List all jobs
python queuectl.py list

# List jobs by state
python queuectl.py list --state pending
python queuectl.py list --state completed
```

### Worker Management

```bash
# Start a single worker
python queuectl.py worker start

# Start multiple workers
python queuectl.py worker start --count 3

# Start workers in daemon mode (keeps running)
python queuectl.py worker start --count 2 --daemon

# Check worker status
python queuectl.py worker status

# Stop all workers gracefully
python queuectl.py worker stop
```

### Dead Letter Queue Operations

```bash
# List jobs in Dead Letter Queue
python queuectl.py dlq list

# Retry a specific job from DLQ
python queuectl.py dlq retry job-id-12345

# Clear all jobs from DLQ
python queuectl.py dlq clear
```

### Configuration Management

```bash
# Show current configuration
python queuectl.py config show

# Set maximum retry attempts
python queuectl.py config set max_retries 5

# Set exponential backoff base
python queuectl.py config set backoff_base 3.0

# Set job execution timeout
python queuectl.py config set max_execution_time 600

# Reset to default configuration
python queuectl.py config reset
```

### Advanced Features

```bash
# List jobs in JSON format
python queuectl.py list --json

# Clean up old completed jobs
python queuectl.py cleanup --days 7

# View detailed status
python queuectl.py status --verbose
```

## 🏗️ Architecture Overview

### Components

1. **Job Model** (`models.py`)
   - Represents individual jobs with metadata
   - Handles state transitions and retry logic
   - JSON serialization support

2. **Database Layer** (`database.py`)
   - SQLite-based persistent storage
   - Thread-safe operations with proper locking
   - Atomic job state updates

3. **Queue Manager** (`queue.py`)
   - Thread-safe job enqueueing and dequeuing
   - Retry scheduling and DLQ management
   - Queue statistics and monitoring

4. **Worker System** (`worker.py`)
   - Multi-threaded job execution
   - Graceful shutdown handling
   - Command execution with timeout support

5. **Configuration** (`config.py`)
   - Persistent configuration management
   - Runtime setting updates
   - Validation and defaults

6. **CLI Interface** (`cli.py`)
   - Comprehensive command-line interface
   - Formatted output and error handling
   - Help documentation

### Job Lifecycle

```
PENDING → PROCESSING → COMPLETED
    ↓         ↓
  FAILED → DEAD (DLQ)
    ↑       ↓
    └── RETRY ←┘
```

1. **PENDING**: Job waiting to be processed
2. **PROCESSING**: Job currently being executed by a worker
3. **COMPLETED**: Job finished successfully
4. **FAILED**: Job failed but can be retried
5. **DEAD**: Job permanently failed, moved to DLQ

### Data Persistence

- **Database**: SQLite database (`queuectl.db`)
- **Configuration**: JSON file (`queuectl.config.json`)
- **Thread Safety**: Row-level locking prevents race conditions
- **Transactions**: Atomic operations ensure data consistency

## ⚙️ Configuration Options

| Setting | Default | Description |
|---------|---------|-------------|
| `max_retries` | 3 | Maximum retry attempts before DLQ |
| `backoff_base` | 2.0 | Base for exponential backoff calculation |
| `max_execution_time` | 300 | Job timeout in seconds |
| `worker_count` | 1 | Default number of workers |
| `db_path` | `queuectl.db` | Database file path |
| `cleanup_days` | 30 | Days to keep completed jobs |

### Retry Logic

Failed jobs are retried using exponential backoff:

```
delay = backoff_base ^ attempts
```

For example, with `backoff_base = 2.0`:
- 1st retry: 2¹ = 2 seconds
- 2nd retry: 2² = 4 seconds  
- 3rd retry: 2³ = 8 seconds

## 🧪 Testing

### Run the Test Suite

```bash
# Run comprehensive tests
python tests/test_queuectl.py

# Run the interactive demo
python tests/demo.py
```

### Test Scenarios Covered

1. **Basic Functionality**
   - Job creation and serialization
   - Queue operations (enqueue, dequeue, status)
   - Worker job execution

2. **Retry Logic**
   - Failed job retry with exponential backoff
   - Dead Letter Queue operations
   - DLQ job retry functionality

3. **Concurrency**
   - Multiple workers processing jobs
   - Thread-safe queue operations
   - Race condition prevention

4. **Persistence**
   - Job data survival across restarts
   - Configuration persistence
   - Database integrity

5. **Edge Cases**
   - Invalid commands
   - Timeout handling
   - Graceful shutdown
   - Configuration validation

## 🐛 Troubleshooting

### Common Issues

**Jobs stuck in PROCESSING state:**
```bash
# Check for stale processing jobs (automatically cleaned after 30 minutes)
python queuectl.py status --verbose

# Manually restart workers if needed
python queuectl.py worker stop
python queuectl.py worker start
```

**Database locked errors:**
```bash
# Stop all workers first
python queuectl.py worker stop

# Check if any processes are still using the database
# Restart the application if necessary
```

**High retry rates:**
```bash
# Check job failure patterns
python queuectl.py list --state failed

# Review Dead Letter Queue
python queuectl.py dlq list

# Adjust configuration if needed
python queuectl.py config set max_retries 2
```

### Debug Mode

For debugging, you can inspect the database directly:

```bash
sqlite3 queuectl.db "SELECT id, command, state, attempts FROM jobs;"
```

## 🚀 Production Deployment

### Recommended Setup

1. **Service Configuration**
   ```bash
   # Create a systemd service (Linux)
   sudo systemctl edit queuectl-workers --force
   ```

2. **Worker Management**
   ```bash
   # Start workers as a background service
   nohup python queuectl.py worker start --count 4 --daemon > workers.log 2>&1 &
   ```

3. **Monitoring**
   ```bash
   # Add to cron for regular status checks
   */5 * * * * /usr/bin/python /path/to/queuectl.py status >> /var/log/queuectl.log
   ```

4. **Backup Strategy**
   ```bash
   # Regular database backups
   cp queuectl.db queuectl.db.backup.$(date +%Y%m%d)
   ```

### Performance Tuning

- **Worker Count**: Match to CPU cores (typically 2-4 workers per core)
- **Timeout Settings**: Adjust based on expected job duration
- **Database Location**: Use SSD storage for better I/O performance
- **Cleanup Schedule**: Regular cleanup of old completed jobs

## 🔧 Development

### Project Structure

```
queuectl/
├── queuectl.py          # CLI entry point
├── src/                 # Source code
│   ├── __init__.py
│   ├── models.py        # Job and result models
│   ├── database.py      # SQLite persistence layer
│   ├── queue.py         # Job queue management
│   ├── worker.py        # Worker and execution logic
│   ├── config.py        # Configuration management
│   └── cli.py           # Command-line interface
├── tests/               # Test suite
│   ├── test_queuectl.py # Comprehensive tests
│   └── demo.py          # Interactive demo
├── requirements.txt     # Dependencies (none needed)
└── README.md           # This file
```

### Adding New Features

1. **New Job Types**: Extend the `Job` class in `models.py`
2. **Custom Execution**: Modify `Worker._execute_command()` in `worker.py`
3. **Additional CLI Commands**: Add to `cli.py` and update the parser
4. **Configuration Options**: Update `Config.DEFAULT_CONFIG` in `config.py`

## 📄 License

This project is provided as-is for educational and evaluation purposes.

## 🤝 Contributing

This is a demonstration project for a coding assignment. For production use, consider:

- Adding comprehensive logging
- Implementing job scheduling (cron-like functionality)
- Adding web dashboard for monitoring
- Implementing job priorities
- Adding metrics and observability
- Enhanced error handling and recovery

---

**QueueCTL** - A robust, production-ready job queue system built with Python.