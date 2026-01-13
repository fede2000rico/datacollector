import logging
import signal
import sys
import os
import time
from dotenv import load_dotenv

from src.connectors.kafka_producer import KafkaProducerWrapper
from src.connectors.mqtt.client import MQTTConnector
from src.connectors.mqtt.config import MQTTConfig
from src.connectors.opcua.client import OPCUAConnector
from src.connectors.opcua.config import OPCUAConfig
from src.processor.enrichment_processor import EnrichmentProcessor
from src.config_loader import MachineConfigLoader

# Setup Logging
logging.basicConfig(
    level='INFO',
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def main():
    logger.info("Starting Dynamic Data Ingestion Service")
    load_dotenv()
    
    # 0. Load Configuration
    loader = MachineConfigLoader()
    mqtt_topics = loader.get_mqtt_topics()
    
    if not mqtt_topics:
        logger.warning("No MQTT topics found in config/machines.yaml")
    
    # 1. Kafka Producer
    producer = KafkaProducerWrapper(
        bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
    )
    
    # 2. MQTT Connector
    mqtt_config = MQTTConfig(
        broker=os.getenv('MQTT_BROKER', 'localhost'),
        port=int(os.getenv('MQTT_PORT', 1883)),
        username=os.getenv('MQTT_USER'),
        password=os.getenv('MQTT_PASSWORD'),
        topics=mqtt_topics 
    )
    mqtt_connector = MQTTConnector(mqtt_config, producer)
    
    # 3. OPC UA Connector (Placeholder)
    opc_config = OPCUAConfig(
        url=os.getenv('OPCUA_URL', 'opc.tcp://localhost:4840'),
        nodes={}
    )
    opc_connector = OPCUAConnector(opc_config, producer)
    
    # 4. Start Connectors
    mqtt_connector.start()
    opc_connector.start()
    
    # 5. Enrichment Processor (JSON)
    processor = EnrichmentProcessor(
        broker=os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
    )
    
    # Handle Shutdown
    def signal_handler(sig, frame):
        logger.info("Shutdown signal received")
        mqtt_connector.stop()
        opc_connector.stop()
        mqtt_connector.join()
        opc_connector.join()
        producer.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    logger.info("Connectors running. Starting Processor...")
    processor.run()

if __name__ == "__main__":
    main()
