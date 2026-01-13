import time
import logging
import signal
import sys
import os
from src.queue_manager import RedisQueueManager
from src.mqtt_worker import MQTTWorker

# Logging Setup
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class Aggregator:
    def __init__(self, qm: RedisQueueManager):
        self.qm = qm
        self.running = True

    def run(self):
        logger.info("Aggregator started. Polling Redis queues...")
        while self.running:
            try:
                # Aggregated POP
                aggregated_data = self.qm.pop_all()
                
                if aggregated_data:
                    logger.info(f"📦 [AGGREGATED BATCH]: {aggregated_data}")
                    # Here you can process the batch (e.g. write to DB, merge strategies, etc.)
                
                time.sleep(1) # Polling interval
                
            except Exception as e:
                logger.error(f"Aggregator error: {e}")
                time.sleep(5)

    def stop(self):
        self.running = False

def main():
    logger.info("Starting MQTT-Redis PoC Ingestion Service")
    
    # 1. Setup Redis
    qm = RedisQueueManager(host='localhost', port=6379)
    
    # 2. Setup MQTT
    broker = os.getenv('MQTT_BROKER', 'localhost')
    port = int(os.getenv('MQTT_PORT', 1883))
    topics = ["data_throughput", "data_temp", "#"] # Listen to everything for PoC
    
    worker = MQTTWorker(broker, port, topics, qm)
    worker.start()
    
    # 3. Setup Aggregator
    aggregator = Aggregator(qm)
    
    # Graceful Shutdown
    def signal_handler(sig, frame):
        logger.info("Shutdown signal received")
        worker.stop()
        aggregator.stop()
        worker.join()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # Run Aggregator in Main Thread (or separate if needed)
    aggregator.run()

if __name__ == "__main__":
    main()
