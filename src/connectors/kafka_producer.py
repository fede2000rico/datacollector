import json
import logging
from kafka import KafkaProducer

logger = logging.getLogger(__name__)

class KafkaProducerWrapper:
    """
    Singleton-like wrapper for Kafka Producer.
    """
    def __init__(self, bootstrap_servers='localhost:9092'):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        logger.info(f"Kafka Producer connected to {bootstrap_servers}")

    def send(self, topic: str, value: dict):
        future = self.producer.send(topic, value)
        # Block for result to ensure delivery (optional, better for reliability in this demo)
        # future.get(timeout=10)
        # For high throughput, don't block.
        logger.debug(f"Sent to Kafka [{topic}]: {value}")

    def close(self):
        self.producer.close()
