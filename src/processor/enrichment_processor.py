import yaml
import json
import os
import logging
import time
from typing import Dict
from confluent_kafka import Consumer, Producer
from src.config_loader import MachineConfigLoader

logger = logging.getLogger(__name__)

class MachineState:
    def __init__(self, machine_id):
        self.machine_id = machine_id
        self.context = {
            "job_id": None,
            "batch_id": None,
            "recipe_id": None
        }
        
    def update_context(self, key, value):
        self.context[key] = value
        logger.info(f"[{self.machine_id}] Updated Context: {key} = {value}")

class EnrichmentProcessor:
    def __init__(self, broker, machines_config='config/machines.yaml'):
        self.broker = broker
        self.loader = MachineConfigLoader(machines_config)
        
        # Initialize State for all machines
        self.machine_states: Dict[str, MachineState] = {}
        for machine in self.loader.config.machines:
            self.machine_states[machine.machine_id] = MachineState(machine.machine_id)
        
        self.producer = Producer({'bootstrap.servers': self.broker})
        
        self.consumer = Consumer({
            'bootstrap.servers': self.broker,
            'group.id': 'enrichment_group',
            'auto.offset.reset': 'latest'
        })
        
    def run(self):
        mqtt_topics = self.loader.get_mqtt_topics()
        all_topics = set(mqtt_topics)
        
        if not all_topics:
            logger.warning("No topics found in config to subscribe to.")
            return

        self.consumer.subscribe(list(all_topics)) 
        logger.info(f"Enrichment Processor subscribing to: {all_topics}")
        
        try:
            while True:
                msg = self.consumer.poll(1.0)
                if msg is None: continue
                if msg.error():
                    logger.error(f"Consumer error: {msg.error()}")
                    continue
                
                topic = msg.topic()
                
                # Lookup source config
                machine, dp = self.loader.get_machine_info_by_address('mqtt', topic)
                
                if not machine or not dp:
                    logger.warning(f"Received message on {topic} but no config found.")
                    continue
                    
                val_str = msg.value().decode('utf-8')
                try:
                    val = json.loads(val_str)
                except:
                    val = val_str
                
                # Retrieve State
                state = self.machine_states.get(machine.machine_id)
                if not state:
                    logger.error(f"State not found for machine {machine.machine_id}")
                    continue

                # Decision: Context Update or Metric Event?
                if dp.type == 'context':
                    state.update_context(dp.key, val)
                
                elif dp.type == 'metric':
                    # Enrich with CURRENT state
                    msg_meta = {
                       "job_id": state.context.get('job_id'),
                       "batch_id": state.context.get('batch_id'),
                       "recipe_id": state.context.get('recipe_id')
                    }
                    
                    data_meta_cfg = self.loader.get_data_metadata(dp.metadata_file)
                    data_meta = {
                        "unit": data_meta_cfg.get('unit'),
                        "description": data_meta_cfg.get('description'),
                        "type": data_meta_cfg.get('type')
                    }
                    
                    # Construct Payload
                    enriched = {
                        "machine_id": machine.machine_id,
                        "metric_name": dp.key,
                        "value": val,
                        "timestamp": time.time(),
                        "message_metadata": msg_meta,
                        "data_metadata": data_meta
                    }
                    
                    # Serialize and Produce (JSON)
                    target_topic = f"enriched_{dp.key}"
                    self.producer.produce(
                        topic=target_topic,
                        key=machine.machine_id.encode('utf-8'),
                        value=json.dumps(enriched).encode('utf-8')
                    )
                    self.producer.poll(0)
                
        except KeyboardInterrupt:
            pass
        finally:
            self.consumer.close()
            self.producer.flush()
