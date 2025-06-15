"""
Agent Communication Service
Handles communication with external agents and agent-specific message processing
"""

import re
import json
from uuid import uuid4
from typing import Dict, Any, Optional

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import AgentCommunicationError, AgentNotFoundError
from telex_queue_processor.shared.constants import CHESS_MOVE_PATTERN, AGENT_URLS
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.models import a2a
from telex_queue_processor.core.helpers import IntegrationManager
from telex_queue_processor.services.http_client import HttpClient


class AgentService:
    """Handles communication with external agents"""
    
    def __init__(self, http_client: HttpClient, integration_manager: IntegrationManager, config, logger):
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.integration_manager = integration_manager
    
    def handle_chess_move(self, text: str, agents: Dict[str, str], channel_id: str, 
                         standard_msg: TelexStandardFormatModel, return_url: str) -> None:
        """
        Handle chess agent move processing
        
        Args:
            text: Message text containing chess move
            agents: Dictionary of agent URLs
            channel_id: Channel ID
            standard_msg: Standard message format
            return_url: URL to send response to
        """
        try:
            chess_move = re.search(CHESS_MOVE_PATTERN, text)
            if not chess_move:
                raise AgentCommunicationError("No valid chess move found in message")
            
            move = chess_move.group(1).strip()
            
            # Create RPC request for chess agent
            rpc_request = a2a.SendMessageRequest(
                params=a2a.MessageSendParams(
                    id=channel_id,
                    sessionId=channel_id,
                    message=a2a.Message(
                        role="user", 
                        parts=[a2a.TextPart(text=move)]
                    ),
                )
            )
            
            # Send to chess agent
            ca_url = agents.get("ca") or AGENT_URLS["ca"]
            response = self.http_client.post(ca_url, json=rpc_request.model_dump())
            
            if not response.ok:
                raise AgentCommunicationError(f"Chess agent request failed: {response.status_code}")
            
            # Parse response
            jsonrpcresult = json.loads(response.text).get("result")
            res_obj = a2a.SendMessageResponse(result=jsonrpcresult)
            
            # Extract message parts
            message_parts = res_obj.result.status.message.parts
            for part in message_parts:
                if part.kind == "text":
                    standard_msg.message += part.text
                elif part.kind == "file":
                    standard_msg.media = [{
                        "id": part.file.name,
                        "file_name": part.file.name,
                        "file_type": part.file.mimeType,
                        "mime_type": part.file.mimeType,
                        "file_link": part.file.uri,
                    }]
            
            # Send response
            self.integration_manager.send_to_telex_channel(return_url, standard_msg)
            
        except Exception as e:
            self.logger.error(f"Error handling chess move: {e}")
            raise AgentCommunicationError(f"Failed to handle chess move: {str(e)}")
    
    def handle_debug_agent(self, text: str, agents: Dict[str, str], channel_id: str,
                          standard_msg: TelexStandardFormatModel, return_url: str) -> None:
        """
        Handle debug agent communication
        
        Args:
            text: Message text
            agents: Dictionary of agent URLs
            channel_id: Channel ID
            standard_msg: Standard message format
            return_url: URL to send response to
        """
        try:
            agent_url = agents.get("debug_agent") or AGENT_URLS["debug_agent"]
            
            # Create RPC request
            rpc_request = a2a.SendMessageRequest(
                params=a2a.MessageSendParams(
                    id=channel_id,
                    sessionId=channel_id,
                    message=a2a.Message(
                        role="user",
                        parts=[a2a.TextPart(text=text)]
                    ),
                )
            )
            
            # Show request being sent
            model_json_string = json.dumps(rpc_request.model_dump(), indent=8)
            standard_msg.message = f"""
Sending the following request to the debug agent
{model_json_string}
"""
            self.integration_manager.send_to_telex_channel(return_url, standard_msg)
            
            # Send request to debug agent
            response = self.http_client.post(agent_url, json=rpc_request.model_dump())
            
            # Show response
            standard_msg.message = f"""
The debug agent responded with the following
{json.dumps(json.loads(response.text), indent=8)}
"""
            self.integration_manager.send_to_telex_channel(return_url, standard_msg)
            
        except Exception as e:
            self.logger.error(f"Error handling debug agent: {e}")
            raise AgentCommunicationError(f"Failed to handle debug agent: {str(e)}")
    
    def send_message_to_agent(self, agent_url: str, message: str, channel_id: str,
                             task_id: Optional[str] = None, **kwargs) -> a2a.SendMessageResponse:
        """
        Send a message to an agent
        
        Args:
            agent_url: Agent URL
            message: Message text
            channel_id: Channel ID
            task_id: Optional task ID
            **kwargs: Additional parameters
            
        Returns:
            Agent response
        """
        try:
            # Create message
            a2a_message = a2a.Message(
                role="user",
                parts=[a2a.TextPart(text=message)],
                messageId=uuid4().hex,
                contextId=channel_id,
                taskId=task_id,
            )
            
            # Create RPC request
            rpc_request = a2a.SendMessageRequest(
                method="message/send",
                id=uuid4().hex,
                params=a2a.MessageSendParams(message=a2a_message),
            )
            
            # Send request
            response = self.http_client.post(agent_url, json=rpc_request.model_dump())
            
            if not response.ok:
                raise AgentCommunicationError(f"Agent request failed: {response.status_code}")
            
            # Parse and return response
            return a2a.SendMessageResponse.model_validate_json(response.text)
            
        except Exception as e:
            self.logger.error(f"Error sending message to agent: {e}")
            raise AgentCommunicationError(f"Failed to send message to agent: {str(e)}")
    
    def get_agent_task_status(self, agent_url: str, task_id: str) -> a2a.GetTaskResponse:
        """
        Get task status from an agent
        
        Args:
            agent_url: Agent URL
            task_id: Task ID
            
        Returns:
            Task status response
        """
        try:
            # Create RPC request
            rpc_request = a2a.GetTaskRequest(
                id=uuid4().hex,
                params=a2a.TaskQueryParams(id=task_id, taskId=task_id, historyLength=0),
            )
            
            # Send request
            response = self.http_client.post(agent_url, json=rpc_request.model_dump())
            
            if not response.ok:
                raise AgentCommunicationError(f"Agent task status request failed: {response.status_code}")
            
            # Parse and return response
            return a2a.GetTaskResponse(**response.json())
            
        except Exception as e:
            self.logger.error(f"Error getting agent task status: {e}")
            raise AgentCommunicationError(f"Failed to get agent task status: {str(e)}")