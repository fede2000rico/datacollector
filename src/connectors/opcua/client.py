import threading
import logging
import time
from typing import Dict
from opcua import Client, ua
from src.connectors.opcua.config import OPCUAConfig
from src.connectors.kafka_producer import KafkaProducerWrapper

logger = logging.getLogger(__name__)

class GenericSubHandler:
    """
    Subscription Handler for OPC UA.
    """
    def __init__(self, key: str, producer: KafkaProducerWrapper):
        self.key = key
        self.producer = producer

    def datachange_notification(self, node, val, data):
        # logger.debug(f"[OPCUA] DataChange {self.key}: {val}")
        # Send to Kafka
        topic = f"data_{self.key}"
        self.producer.send(topic, val)

class OPCUAConnector(threading.Thread):
    def __init__(self, config: OPCUAConfig, producer: KafkaProducerWrapper):
        super().__init__()
        self.config = config
        self.producer = producer
        self.running = True
        self.client = Client(self.config.url)
        self.handlers = []

    def run(self):
        logger.info(f"[OPCUAConnector] Connecting to {self.config.url}...")
        try:
            self.client.connect()
            logger.info("[OPCUAConnector] Connected.")
            
            # Setup subscriptions
            sub = self.client.create_subscription(500, self) # 500ms period (dummy handler)
            # Wait, create_subscription takes a handler object usually?
            # Or we create separate subscriptions?
            # Let's create one subscription and add monitored items with different handlers?
            # Or pass a handler that knows the mapping?
            # The library `opcua` (python-opcua) `create_subscription` takes a handler object.
            # But that handler receives all changes. We need to distinguish WHICH node changed.
            # The `datachange_notification` receives `node`. We can check node vs config.
            
            # Let's use a smarter handler
            handler = MasterSubHandler(self.config.nodes, self.producer)
            sub = self.client.create_subscription(500, handler)
            
            for key, node_id in self.config.nodes.items():
                node = self.client.get_node(node_id)
                handle = sub.subscribe_data_change(node)
                logger.info(f"[OPCUAConnector] Subscribed to {key} ({node_id})")
                
            while self.running:
                time.sleep(1)
                
        except Exception as e:
            logger.error(f"[OPCUAConnector] Error: {e}")
        finally:
            try:
                self.client.disconnect()
            except:
                pass

    def stop(self):
        self.running = False

class MasterSubHandler:
    def __init__(self, node_map: Dict[str, str], producer: KafkaProducerWrapper):
        self.node_map = node_map # map key -> node_id
        # Reverse map for fast lookup: node_id -> key? 
        # NodeIDs from notification might be objects, not strings. 
        # Simple string matching might be tricky.
        # But `datachange_notification` gets `node` object. `node.nodeid.to_string()`?
        self.producer = producer
        # Let's try to identify by node handle? 
        # Actually, simpler approach: One handler per Node if we could, but create_subscription takes one handler.
        # Let's just lookup.

    def datachange_notification(self, node, val, data):
        try:
            nid = node.nodeid.to_string()
            # Find key for this NID
            # This is O(N), but N is small (nodes monitored). Optimizable.
            found_key = None
            for key, target_nid in self.node_map.items():
                 if target_nid == nid:
                     found_key = key
                     break
            
            if found_key:
                topic = f"data_{found_key}"
                self.producer.send(topic, val)
            else:
                # Might be formating difference in NodeID string
                logger.debug(f"Received from unknown node: {nid}")
        except Exception as e:
            logger.error(f"Error in handler: {e}")
