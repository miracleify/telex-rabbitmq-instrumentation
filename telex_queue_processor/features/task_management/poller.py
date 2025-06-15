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
from telex_queue_processor.core.helpers import ChannelManager
from telex_queue_processor.core.database import DatabaseService


class TaskPoller:
    """Polls and updates pending tasks"""
    
    def __init__(self, redis_client, http_client, db_service: DatabaseService, integration_manager: IntegrationManager, config, logger):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.integration_manager = integration_manager
        self.channel_manager = ChannelManager(db_service=db_service, redis_client=redis_client)

    def get_tasks_that_require_polling(self) -> List[DMTask]:
        """Get all tasks that are in blocking states and need polling"""
        tasks_to_poll = []
        
        for channel_id in self.channel_manager.list_channels():
            task = self.channel_manager.get_channel_top_task(channel_id)
            if task and task.state in task.blocking_task_states:
                tasks_to_poll.append(task)
                
        return tasks_to_poll
    
    def poll_and_update_pending_tasks(self) -> str:
        """
        Poll all pending tasks and update their status
        
        Returns:
            Success message
        """
        try:
            # Get tasks that require polling (blocking states only)
            tasks_to_poll = self.get_tasks_that_require_polling()
            
            processed_count = 0
            
            for task in tasks_to_poll:
                try:
                    processed_count += 1
                    self._process_single_task(task)
                except Exception as e:
                    self.logger.error(f"Error processing task {task.task_id}: {e}")
                    continue
            
            self.logger.info(f"Processed {processed_count} pending tasks")
            return f"Finished polling {processed_count} pending tasks"
            
        except Exception as e:
            self.logger.error(f"Error in poll_and_update_pending_tasks: {e}")
            raise TaskManagementError(f"Failed to poll pending tasks: {str(e)}")
    
    def _process_single_task(self, task: DMTask) -> None:
        """Process a single task entry"""
        
        # Setup variables
        task_id = task.task_id
        return_url = task.return_url
        channel_id = task.channel_id
        org_id = task.org_id
        agent = task.agent
        old_state = task.state
        
        # Create RPC request to check task status
        rpc_request = a2a.GetMessageRequest(
            id=uuid4().hex,
            params=a2a.TaskQueryParams(id=task_id, taskId=task.task_id, historyLength=0),
        )

        print(agent.base_url, rpc_request.model_dump_json())
        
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
                # Task not found, remove from channel
                self.channel_manager.remove_task_from_channel(channel_id, task_id)
            return
        
        # Get updated task
        updated_task = a2a_response.result
        if not updated_task:
            self.logger.warning(f"Task {task.task_id} returned no result")
            return
        
        task_state = updated_task.status.state
        
        # Check if state changed
        if task_state != old_state:
            self.logger.info(f"Task {task_id} state changed: {old_state} → {task_state}")
            
            # Update task state
            task.state = task_state
            self.channel_manager.update_task_in_channel(task)
            
            # Create standard message format for response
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
            
            # Send response if there's a return URL and task has completed or needs user interaction
            if return_url and (task_state in a2a.terminal_task_state or task_state not in task.blocking_task_states):
                self.integration_manager.send_to_dm_channel(return_url, standard_msg)
        else:
            self.logger.debug(f"Task {task_id} state unchanged: {task_state}")
    
    def poll_single_task_by_id(self, channel_id: str, task_id: str) -> dict:
        """
        Poll a specific task by channel and task ID
        
        Returns:
            Dictionary with polling result information
        """
        task = self.channel_manager.get_channel_top_task(channel_id)
        
        if not task or task.task_id != task_id:
            return {
                "task_id": task_id,
                "status": "not_found",
                "message": "Task not found or not at top of channel queue"
            }
        
        if task.state not in task.blocking_task_states:
            return {
                "task_id": task_id,
                "status": "not_polling",
                "current_state": task.state,
                "message": "Task is not in a blocking state"
            }
        
        old_state = task.state
        
        try:
            self._process_single_task(task)
            
            # Get updated task to check if state changed
            updated_task = self.channel_manager.get_channel_top_task(channel_id)
            new_state = updated_task.state if updated_task else task.state
            
            if new_state != old_state:
                action = "stop_polling" if new_state not in task.blocking_task_states else "continue_polling"
                return {
                    "task_id": task_id,
                    "status": "updated",
                    "old_state": old_state,
                    "new_state": new_state,
                    "action": action
                }
            else:
                return {
                    "task_id": task_id,
                    "status": "no_change",
                    "current_state": old_state,
                    "action": "continue_polling"
                }
                
        except Exception as e:
            self.logger.error(f"Error polling task {task_id}: {e}")
            return {
                "task_id": task_id,
                "status": "error",
                "message": str(e)
            }
    
    async def run_polling_loop(self, poll_interval: int = 5):
        """Run the polling loop with specified interval"""
        print(f"🔄 Starting TaskPoller loop (interval: {poll_interval}s)...")
        
        self._running = True
        
        while self._running:
            tasks_to_poll = self.get_tasks_that_require_polling()
            
            if tasks_to_poll:
                print(f"📋 Found {len(tasks_to_poll)} tasks requiring polling...")
                
                for task in tasks_to_poll:
                    try:
                        self._process_single_task(task)
                        print(f"[{task.channel_id[:8]}:{task.task_id[:8]}] → {task.state}")
                    except Exception as e:
                        print(f"❌ Error processing task {task.task_id[:8]}: {e}")
            else:
                print("✅ No tasks requiring polling")
            
            await asyncio.sleep(poll_interval)
    
    def stop(self):
        """Stop the polling loop"""
        self._running = False


if __name__ == "__main__":
    import asyncio
    import signal
    from telex_queue_processor.config.app_config import AppConfig
    from telex_queue_processor.services.redis import RedisService
    from telex_queue_processor.core.helpers import IntegrationManager
    from telex_queue_processor.services.http_client import HttpClient
    from telex_queue_processor.core.database import DatabaseService

    config = AppConfig()
    redis_service = RedisService(config)
    db_service = DatabaseService(config)
    redis_client = redis_service.get_client()
    
    http_client = HttpClient()
    integration_manager = IntegrationManager(db_service, http_client)
    
    task_poller = TaskPoller(
        redis_client=redis_client,
        http_client=http_client,
        db_service=db_service,
        integration_manager=integration_manager,
        config=config,
        logger=logger
    )
    
    def signal_handler(signum, frame):
        print("\n🛑 Shutting down gracefully...")
        task_poller.stop()
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        asyncio.run(task_poller.run_polling_loop(poll_interval=5))
    except KeyboardInterrupt:
        pass
    
    print("✅ TaskPoller stopped")