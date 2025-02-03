from datetime import datetime
from typing import Optional
from pydantic import BaseModel, SecretStr

class DatabaseConfig(BaseModel):
    hostname: str
    database: str
    username: str
    password: SecretStr
    port: int

    class Config:
        frozen = True

class QueryResult(BaseModel):
    """Base model for query results that can be extended for specific tables"""
    class Config:
        arbitrary_types_allowed = True
        from_attributes = True

class User(QueryResult):
    """Example user model - adjust fields based on your actual users table schema"""
    id: str
    email: str
    created_at: Optional[datetime] = None
    
    class Config:
        extra = "allow" 