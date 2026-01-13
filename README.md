# MQTT Message Aggregator

This project provides a Python-based service that listens to multiple MQTT topics, merges messages belonging to the same logical group into a single payload, and publishes the result. It uses Redis for persistence and handling synchronization between message streams.

## Structure

```
```
src/
├── config.py         # Configuration loader
├── main.py           # Service entry point
└── merger.py         # Core logic (Thread-based)
testing/
└── test_merger.py    # Unit tests
config.json           # Grouping definitions
.env                  # Environment variables (credentials)
requirements.txt      # Python dependencies
```

## Setup

1.  **Install Dependencies**
    ```bash
    pip install -r requirements.txt
    ```

2.  **Configuration**
    *   Edit `.env` for MQTT broker and Redis connection details.
    *   Edit `config.json` to define your aggregation groups.
        *   `group_id`: Unique ID for the group.
        *   `topics`: List of topics to merge.
        *   `output_topic`: Where to publish the result.
        *   `timeout`: Max seconds to wait for all messages in the group.

3.  **Run**
    ```bash
    python3 src/main.py
    ```

## Testing

To run the full test suite:
```bash
python3 -m unittest testing/test_merger.py
```

## Scalability Considerations

If the volume of messages increases significantly:

1.  **Redis Cluster**: The current solution uses a single Redis instance. For high throughput, switch to a Redis Cluster. The `merger.py` can be easily adapted to use `redis-py-cluster`.
2.  **Sharding**:
    *   Run multiple instances of this script.
    *   Use **Shared Subscriptions** (MQTT v5) so that brokers load-balance messages across instances: `$share/group/topic`.
    *   Alternatively, manually shard by configuring different `config.json` files for different instances (e.g., Instance A handles `group_1` to `group_100`, Instance B handles `group_101`...).
3.  **Asynchronous I/O**:
    *   The current implementation uses threads (`threading.Thread`). For extremely high concurrency (10k+ active groups), migrating to `asyncio` with `aiomqtt` and `aioredis` would reduce memory overhead per connection/context, though the current polling mechanism in the thread is already efficient for CPU-bound merging logic.
4.  **Message Queue**:
    *   If the processing logic becomes heavy, decouple consumption and processing further using a robust message queue (e.g., Kafka) instead of internal Python queues.

## Logic Implementation

The core logic resides in `MergerEngine` (Thread).
- **Persistence**: It uses Redis Hashes to store partial messages (`merger:{group_id}`).
- **Atomic Operations**: Redis is used as the source of truth, ensuring that if multiple processes (or threads) were theoretically touching the same group (not simple with standard MQTT unless sharded), they would see consistent state.
- **Timeouts**: A periodic check scans for groups that have exceeded their `timeout` window and publishes partial results with an error flag.
