from typing import List, Union, Optional, Literal
from pydantic import BaseModel, Field

# Sources
class MQTTSource(BaseModel):
    protocol: Literal['mqtt']
    topic: str
    qos: int = 0

class OPCUASource(BaseModel):
    protocol: Literal['opcua']
    node_id: str
    namespace: int = 2

# Data Definition
class DataPoint(BaseModel):
    key: str
    type: Literal['metric', 'context'] = 'metric' # 'metric' = enriched timeseries, 'context' = updates state
    source: Union[MQTTSource, OPCUASource] = Field(..., discriminator='protocol')
    metadata_file: Optional[str] = None # Required if type is 'metric'

# Machine & Global
class MachineConfig(BaseModel):
    machine_id: str
    data_points: List[DataPoint]

class GlobalConfig(BaseModel):
    machines: List[MachineConfig]
