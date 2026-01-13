from pydantic import BaseModel
from typing import Any
from src.message_metadata import MessageMetadata

class StatusMetric(BaseModel):
    value: int
    name: str = "status"
    unit: str
    description: str
    message_metadata: MessageMetadata
