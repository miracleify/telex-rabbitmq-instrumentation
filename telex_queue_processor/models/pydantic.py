from pydantic import BaseModel, HttpUrl
from typing import List, Optional, Dict, Any

class NodeModel(BaseModel):
    id: str
    name: str
    settings: Dict[str, Any] = {}
    is_filter: bool
    to_channel: bool
    json_url: HttpUrl
    target_url: Optional[HttpUrl] = None


class DagModel(BaseModel):
    integrations: List[NodeModel]


class MessageContentModel(BaseModel):
    channel_id: str
    message: str
    thread_id: Optional[str] = None
    type: str
    user_id: str


class MessagePayloadModel(BaseModel):
    channel_id: str
    message_content: MessageContentModel
    return_url: HttpUrl


class IntegrationDetailsModel(BaseModel):
    target_url: Optional[HttpUrl]
    integration_type: Optional[str]


class ChannelIntegrationModel(BaseModel):
    channel_id: str
    integration_json_url: HttpUrl
    integration_name: str
    webhook_url: HttpUrl
    settings: List[Dict[str, Any]]


class GroupedIntervalModel(BaseModel):
    interval: str
    channels: List[ChannelIntegrationModel]


class CeleryTaskModel(BaseModel):
    job_id: str
    interval: str
    settings: Dict[str, Any]


class DatabaseRowModel(BaseModel):
    column_names: List[str]
    values: List[Any]
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]):
        return cls(
            column_names=list(data.keys()),
            values=list(data.values())
        )
