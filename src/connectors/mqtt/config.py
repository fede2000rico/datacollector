from pydantic import BaseModel
from typing import Optional, List

class MQTTConfig(BaseModel):
    broker: str
    port: int = 1883
    username: Optional[str] = None
    password: Optional[str] = None
    keepalive: int = 60
    topics: List[str] = ["sensors/#"]
