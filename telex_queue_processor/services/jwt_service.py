from datetime import datetime, timedelta
from typing import Optional
import jwt

class JWTService:
    """Utility to create JWTs for agents."""

    @staticmethod
    def create_agent_token(
        agent_id: str,
        secret: str,
        expiry_in_seconds: int,
        algorithm: str = "HS256",
    ) -> str:
        now = datetime.now()
        payload = {
            "sub": agent_id,
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(seconds=expiry_in_seconds)).timestamp()),
        }
        token = jwt.encode(payload, secret, algorithm=algorithm)
        
        if isinstance(token, bytes):
            token = token.decode("utf-8")
        return token