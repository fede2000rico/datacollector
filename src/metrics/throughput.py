from pydantic import BaseModel
from typing import Any
from src.message_metadata import MessageMetadata

class ThroughputMetric(BaseModel):
    value: float
    name: str = "throughput"
    unit: str
    description: str
    message_metadata: MessageMetadata
