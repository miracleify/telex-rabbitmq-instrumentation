from pydantic import BaseModel

class TelexStandardFormatModel(BaseModel):
    event_name: str
    username: str
    message: str
    status: str