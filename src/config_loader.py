import yaml
import json
import os
import logging
from typing import List, Dict, Tuple, Optional
from src.models.config import GlobalConfig, MachineConfig, DataPoint

logger = logging.getLogger(__name__)

class MachineConfigLoader:
    def __init__(self, config_path="config/machines.yaml", schemas_dir="schemas"):
        self.config_path = config_path
        self.schemas_dir = schemas_dir
        self.config: GlobalConfig = self._load_config()
        self.data_metadata_cache = {}
        
        # Optimization: Pre-index mappings
        self._address_map: Dict[str, Tuple[MachineConfig, DataPoint]] = {} # "protocol:address" -> (Machine, DataPoint)
        self._build_index()

    def _load_config(self) -> GlobalConfig:
        if not os.path.exists(self.config_path):
             logger.error(f"Config file not found: {self.config_path}")
             return GlobalConfig(machines=[])
        with open(self.config_path, 'r') as f:
            data = yaml.safe_load(f)
            return GlobalConfig.model_validate(data)
            
    def _build_index(self):
        """Indexes all datapoints by their unique address (protocol + address)"""
        for machine in self.config.machines:
            for dp in machine.data_points:
                # Key format: "mqtt:topic" or "opcua:nodeid"
                if dp.source.protocol == 'mqtt':
                    key = f"mqtt:{dp.source.topic}"
                elif dp.source.protocol == 'opcua':
                    key = f"opcua:{dp.source.node_id}"
                else:
                    continue
                self._address_map[key] = (machine, dp)

    def get_machine_info_by_address(self, protocol: str, address: str) -> Tuple[Optional[MachineConfig], Optional[DataPoint]]:
        """
        Reverse lookup using the pre-built index.
        """
        key = f"{protocol}:{address}"
        if key in self._address_map:
            return self._address_map[key]
        return None, None

    def get_mqtt_topics(self) -> List[str]:
        topics = []
        for machine in self.config.machines:
            for dp in machine.data_points:
                if dp.source.protocol == 'mqtt':
                    topics.append(dp.source.topic)
        return list(set(topics))

    def get_opc_nodes(self) -> Dict[str, str]:
        # Implementation for OPC nodes if needed
        return {}

    def get_data_metadata(self, filename: Optional[str]):
        if not filename:
            return {}
        if filename not in self.data_metadata_cache:
            path = os.path.join(self.schemas_dir, filename)
            if not os.path.exists(path):
                logger.warning(f"Metadata file {filename} not found.")
                # Default fallback?
                return {"name": "unknown", "type": "string", "unit": None, "description": "Missing metadata"}
                
            with open(path, 'r') as f:
                self.data_metadata_cache[filename] = json.load(f)
        return self.data_metadata_cache[filename]

