"""
Task Poller
Polls and updates pending tasks from agents
"""

import json
from uuid import uuid4
from datetime import datetime
from typing import List

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import TaskManagementError, TaskNotFoundError
from telex_queue_processor.models.integrations import DMTask, TelexStandardFormatModel
from telex_queue_processor.models import a2a
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.core.helpers import (
    IntegrationManager
)

class TaskPoller:
    """Polls and updates pending tasks"""
    
    def __init__(self, redis_client, http_client, integration_manager: IntegrationManager, config, logger):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.integration_manager = integration_manager
    
    def poll_and_update_pending_tasks(self) -> str:
        """
        Poll all pending tasks and update their status
        
        Returns:
            Success message
        """
        try:
            # Fetch all tasks in the queue
            task_entries = self.redis_client.zrange(redis_keys.task_list, 0, -1)
            
            processed_count = 0
            
            for entry_json in task_entries:
                try:
                    processed_count += 1
                    self._process_single_task(entry_json)
                except Exception as e:
                    self.logger.error(f"Error processing task: {e}")
                    # Remove invalid task entries
                    self.redis_client.zrem(redis_keys.task_list, entry_json)
                    continue
            
            self.logger.info(f"Processed {processed_count} pending tasks")
            return f"Finished polling {processed_count} pending tasks"
            
        except Exception as e:
            self.logger.error(f"Error in poll_and_update_pending_tasks: {e}")
            raise TaskManagementError(f"Failed to poll pending tasks: {str(e)}")
    
    def _process_single_task(self, entry_json: str) -> None:
        """Process a single task entry"""
        try:
            # Parse task
            task = DMTask.model_validate_json(entry_json)
        except Exception as e:
            self.logger.error(f"Invalid task JSON in task_list: {e}")
            self.redis_client.zrem(redis_keys.task_list, entry_json)
            return
        
        # Setup variables
        meta_key = redis_keys.channel_meta_prefix + task.channel_id
        task_id = task.task_id
        return_url = task.return_url
        channel_id = task.channel_id
        org_id = task.org_id
        agent = task.agent
        
        # Create RPC request to check task status
        rpc_request = a2a.GetMessageRequest(
            id=uuid4().hex,
            params=a2a.TaskQueryParams(id=task_id, taskId=task_id, historyLength=0),
        )
        
        try:
            # Query agent for task status
            response = self.http_client.post(agent.base_url, json=rpc_request.model_dump())
            a2a_response = a2a.GetTaskResponse(**response.json())
        except Exception as e:
            self.logger.error(f"Failed polling task {task.task_id}: {e}")
            return
        
        # Handle errors
        if a2a_response.error:
            self.logger.error(f"A2A error on task {task.task_id}: {a2a_response.error.message}")
            
            # Remove task if not found
            if a2a_response.error.code == a2a.TaskNotFoundError().code:
                self.redis_client.zrem(redis_keys.task_list, entry_json)
            return
        
        # Get updated task
        updated_task = a2a_response.result
        if not updated_task:
            self.logger.warning(f"Task {task.task_id} returned no result")
            return
        
        task_state = updated_task.status.state
        
        # Create standard message format
        standard_msg = TelexStandardFormatModel(
            message="", channel_id=channel_id, org_id=org_id, is_dm=True, media=[]
        )
        
        # Extract message content from task
        if updated_task.status.message:
            for part in updated_task.status.message.parts:
                if part.kind == "text":
                    standard_msg.message += part.text
                elif part.kind == "file":
                    standard_msg.media.append({
                        "id": part.file.name,
                        "file_name": part.file.name,
                        "file_type": part.file.mimeType,
                        "mime_type": part.file.mimeType,
                        "file_link": part.file.uri,
                    })
        
        standard_msg.state = task_state
        
        # Handle task completion or continuation
        tasks_key = redis_keys.channel_tasks_prefix + channel_id
        
        if task_state in a2a.terminal_task_state:
            # Task is complete - remove from queue
            self.redis_client.zrem(redis_keys.task_list, entry_json)
        
        # Update task in channel tasks
        updated_dm_task = DMTask(
            task_id=updated_task.id,
            state=task_state,
            agent=agent,
            return_url=return_url,
            channel_id=channel_id,
            org_id=org_id,
        )
        
        self.redis_client.lpop(tasks_key)
        self.redis_client.lpush(tasks_key, updated_dm_task.model_dump_json())
        
        # Send response if there's a return URL
        if return_url:
            self.integration_manager.send_to_dm_channel(return_url, standard_msg)