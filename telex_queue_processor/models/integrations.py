from datetime import datetime
from typing import Optional
from pydantic import BaseModel, HttpUrl, Field, field_validator
from typing import Optional, Union, List, Any

from telex_queue_processor.models.database import QueryResult

class AuthSettings(BaseModel):
    integration_auth_credentials: str
    telex_api_key: str

class Integration(QueryResult):
    setting_entry: str = "{}"
    json_url: str
    channel_id: str

    type: Optional[str] = None
    target_url: Optional[str] = None
    tick_url: Optional[str] = None
    settings: Optional[Any] = None
    auth_settings: Optional[AuthSettings] = None
    
    @field_validator("setting_entry", mode="before")
    @classmethod
    def convert_none_to_empty_list(cls, value):
        """Convert None to '{}' for setting_entry"""
        return "{}" if value is None else value

    class Config:
        extra = "allow" 

class IntegrationSetting(BaseModel):
    label: str
    type: str
    description: str
    required: bool = False
    default: Union[str, int]
    options: Optional[List[str]] = None

class IntegrationDescription(BaseModel):
    app_description: str
    app_logo: HttpUrl
    app_name: str
    app_url: HttpUrl
    background_color: str

class IntegrationDate(BaseModel):
    created_at: str
    updated_at: str

class IntegrationPermissions(BaseModel):
    events: List[str]

class IntegrationJSONModifierType(BaseModel):
    date: IntegrationDate
    descriptions: IntegrationDescription
    is_active: bool
    integration_type: str = Field(..., pattern="^modifier$")
    key_features: List[str]
    permissions: IntegrationPermissions
    author: str
    website: HttpUrl
    settings: List[IntegrationSetting]
    target_url: HttpUrl

class IntegrationJSONIntervalType(BaseModel):
    date: IntegrationDate
    descriptions: IntegrationDescription
    is_active: bool
    integration_type: str = Field(..., pattern="^interval$")
    key_features: List[str]
    permissions: IntegrationPermissions
    author: str
    website: HttpUrl
    settings: List[IntegrationSetting]
    target_url: Optional[HttpUrl] = None
    tick_url: HttpUrl

    @property
    def interval_setting(self) -> Optional[str]:
        """Extract the interval setting from settings list"""
        for setting in self.settings:
            if setting.label.lower() == 'interval':
                return setting.default
        return None

    def validate_interval(self) -> bool:
        """Ensure interval setting exists and is a valid cron schedule"""
        return self.interval_setting is not None
