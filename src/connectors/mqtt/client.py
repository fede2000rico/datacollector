import threading
import logging
import json
import paho.mqtt.client as mqtt
from src.connectors.mqtt.config import MQTTConfig
from src.connectors.kafka_producer import KafkaProducerWrapper

logger = logging.getLogger(__name__)

class MQTTConnector(threading.Thread):
    """
    Connects to MQTT broker and forwards incoming messages to Kafka.
    """
    def __init__(self, config: MQTTConfig, producer: KafkaProducerWrapper):
        super().__init__()
        self.config = config
        self.producer = producer
        self.running = True
        
        # Paho Client
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        if self.config.username and self.config.password:
            self.client.username_pw_set(self.config.username, self.config.password)
            
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message

    def on_connect(self, client, userdata, flags, rc):
        logger.info(f"[MQTTConnector] Connected to {self.config.broker} with result {rc}")
        # Subscribe to all topics
        for t in self.config.topics:
            client.subscribe(t)
            logger.info(f"[MQTTConnector] Subscribed to {t}")

    def on_message(self, client, userdata, msg):
        try:
            payload = msg.payload.decode('utf-8')
            # Try parsing JSON to ensure it's valid, otherwise send raw string
            try:
                val = json.loads(payload)
                # Unwrap if necessary (legacy support)
                if isinstance(val, dict) and 'val' in val:
                   val = val['val']
            except:
                val = payload
                
            # Publish to Kafka. 
            # We use the MQTT topic as the Kafka topic directly (Pass-through).
            kafka_topic = msg.topic
            
            # Send (using json serialization implicit in producer or raw?)
            # The producer wrapper currently does json.dumps. 
            # If val is string, it dumps it as string.
            self.producer.send(kafka_topic, val)
            # logger.debug(f"[MQTTConnector] Forwarded {msg.topic}")
            
        except Exception as e:
            logger.error(f"[MQTTConnector] Error processing message: {e}")

    def run(self):
        logger.info("[MQTTConnector] Starting...")
        try:
            self.client.connect(self.config.broker, self.config.port, self.config.keepalive)
            self.client.loop_start()
            
            while self.running:
                threading.Event().wait(1)
                
        except Exception as e:
            logger.error(f"[MQTTConnector] Connection failed: {e}")
        finally:
            self.client.loop_stop()

    def stop(self):
        self.running = False
