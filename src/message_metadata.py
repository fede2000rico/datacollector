from pydantic import BaseModel
from typing import Optional

class MessageMetadata(BaseModel):
    """
    Business context metadata shared across the reading group.
    """
    machine_id: Optional[str] = None
    job_id: Optional[str] = None
    batch_id: Optional[str] = None
    recipe: Optional[str] = None
