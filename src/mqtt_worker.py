import threading
import json
import logging
import time
import paho.mqtt.client as mqtt
from src.queue_manager import RedisQueueManager

logger = logging.getLogger(__name__)

class MQTTWorker(threading.Thread):
    def __init__(self, broker, port, topics, queue_manager: RedisQueueManager):
        super().__init__()
        self.broker = broker
        self.port = port
        self.topics = topics
        self.qm = queue_manager
        self._stop_event = threading.Event()
        self.client = mqtt.Client()
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message

    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("Connected to MQTT Broker!")
            for t in self.topics:
                client.subscribe(t)
                logger.info(f"Subscribed to {t}")
        else:
            logger.error(f"Failed to connect, return code {rc}")

    def on_message(self, client, userdata, msg):
        """
        Receives message, extracts key (topic) and value (payload).
        Pushes to Redis Queue.
        """
        try:
            topic = msg.topic
            payload_str = msg.payload.decode('utf-8')
            
            # Try to parse JSON, otherwise use raw string
            try:
                payload = json.loads(payload_str)
            except:
                payload = payload_str
            
            # PUSH to Redis Queue
            # Key = Topic
            self.qm.push(topic, payload)
            # logger.debug(f"Ingested {topic} -> Redis")
            
        except Exception as e:
            logger.error(f"Error processing MQTT message: {e}")

    def run(self):
        logger.info(f"Starting MQTT Worker connecting to {self.broker}:{self.port}")
        try:
            self.client.connect(self.broker, self.port, 60)
            self.client.loop_start()
            
            while not self._stop_event.is_set():
                time.sleep(1)
                
            self.client.loop_stop()
            self.client.disconnect()
            logger.info("MQTT Worker Stopped")
        except Exception as e:
            logger.error(f"MQTT Worker Crash: {e}")

    def stop(self):
        self._stop_event.set()
