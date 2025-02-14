from pydantic import BaseModel
from typing import List, Any

class TelexStandardFormatModel(BaseModel):
    event_name: str
    username: str
    message: str
    status: str


class OutputIntegration(BaseModel):
    target_url: str
    settings: List[Any]