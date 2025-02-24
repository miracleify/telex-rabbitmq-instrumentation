from pydantic import BaseModel
from typing import List, Any, Optional

class TelexStandardFormatModel(BaseModel):
    message: str
    event_name: Optional[str] = None
    username: Optional[str] = None
    status: Optional[str] = None
    channel_id: Optional[str] = None
    org_id: Optional[str] = None
    thread_id: Optional[str] = None
    type: Optional[str] = None
    user_id: Optional[str] = None


class OutputIntegration(BaseModel):
    target_url: str
    settings: List[Any]

class IntervalIntegration(BaseModel):
    target_url: str
    channel_id: str
    settings: List[Any]