from pydantic import BaseModel
from typing import Dict

class OPCUAConfig(BaseModel):
    url: str = "opc.tcp://localhost:4840"
    # Map friendly key names (for Kafka topics) to NodeIDs
    # e.g. {"pressure": "ns=2;i=2", "temperature": "ns=2;i=3"}
    nodes: Dict[str, str] = {}
