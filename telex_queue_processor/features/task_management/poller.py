"""
Task Poller with Exponential Backoff
Polls and updates pending tasks from agents with retry logic stored in DMTask
"""

import json
import asyncio
import random
import time
from uuid import uuid4
from datetime import datetime, timedelta
from typing import List, Optional

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import TaskManagementError, TaskNotFoundError
from telex_queue_processor.models.integrations import DMTask, TelexStandardFormatModel
from telex_queue_processor.models import a2a
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.core.helpers import (
    IntegrationManager,
    MessageSender
)
from telex_queue_processor.core.helpers import ChannelManager, LoggingManager
from telex_queue_processor.core.database import DatabaseService


class TaskPoller:
    """Polls and updates pending tasks with exponential backoff retry logic"""
    
    def __init__(self, redis_client, http_client, db_service: DatabaseService, integration_manager: IntegrationManager, config, logger):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.integration_manager = integration_manager
        self.message_sender = MessageSender(http_client=http_client, config=config, logger=logger)
        self.channel_manager = ChannelManager(db_service=db_service, redis_client=redis_client)
        
        # Retry configuration
        self.max_retry_attempts = 10
        self.base_retry_delay = 1.0  # 1 second
        self.max_retry_delay = 180.0  # 3 minutes

    def _should_poll_task(self, task: DMTask) -> bool:
        """Check if a task should be polled based on retry state"""
        # If task doesn't have retry fields, initialize them
        if not hasattr(task, 'retry_attempt_count'):
            task.retry_attempt_count = 0
            task.retry_next_attempt_time = None
            task.retry_consecutive_failures = 0
            task.retry_is_exhausted = False
        
        # Don't poll exhausted tasks
        if task.retry_is_exhausted:
            return False
        
        # Don't poll if we've exceeded max attempts
        if task.retry_attempt_count >= self.max_retry_attempts:
            task.retry_is_exhausted = True
            return False
        
        # Always poll if no next attempt time is set
        if task.retry_next_attempt_time is None:
            return True
        
        # Check if enough time has passed
        return datetime.now() >= task.retry_next_attempt_time

    def _calculate_next_delay(self, consecutive_failures: int, add_jitter: bool = True) -> float:
        """Calculate the next delay using exponential backoff"""
        # Exponential backoff: base_delay * (2 ^ consecutive_failures)
        delay = min(self.max_retry_delay, self.base_retry_delay * (2 ** consecutive_failures))
        
        # Add jitter to prevent thundering herd (±25% randomness)
        if add_jitter:
            jitter = delay * 0.25
            delay = delay + random.uniform(-jitter, jitter)
        
        return max(0, delay)

    def _record_task_attempt(self, task: DMTask, success: bool):
        """Record an attempt and update task retry state"""
        # Initialize retry fields if they don't exist
        if not hasattr(task, 'retry_attempt_count'):
            task.retry_attempt_count = 0
            task.retry_next_attempt_time = None
            task.retry_consecutive_failures = 0
            task.retry_is_exhausted = False
        
        task.retry_attempt_count += 1
        
        if success:
            # Reset consecutive failures on success
            task.retry_consecutive_failures = 0
            task.retry_next_attempt_time = None
            task.retry_is_exhausted = False
        else:
            # Increment consecutive failures and calculate next attempt time
            task.retry_consecutive_failures += 1
            
            if task.retry_attempt_count >= self.max_retry_attempts:
                task.retry_is_exhausted = True
                task.retry_next_attempt_time = None
                self.logger.warning(f"Task {task.task_id} exhausted after {self.max_retry_attempts} attempts")
            else:
                delay = self._calculate_next_delay(task.retry_consecutive_failures)
                task.retry_next_attempt_time = datetime.now() + timedelta(seconds=delay)
                self.logger.debug(f"Task {task.task_id} failed, next attempt in {delay:.1f}s")

    def _reset_task_retry_state(self, task: DMTask):
        """Reset retry state when task state changes"""
        task.retry_attempt_count = 0
        task.retry_consecutive_failures = 0
        task.retry_next_attempt_time = None
        task.retry_is_exhausted = False

    def get_tasks_that_require_polling(self) -> List[DMTask]:
        """Get all tasks that are in blocking states and need polling"""
        tasks_to_poll = []
        
        for channel_id in self.channel_manager.list_channels():
            task = self.channel_manager.get_channel_top_task(channel_id)
            if task and task.is_in_blocking_state and self._should_poll_task(task):
                tasks_to_poll.append(task)
                
        return tasks_to_poll
    
    def poll_and_update_pending_tasks(self) -> str:
        """
        Poll all pending tasks and update their status with exponential backoff
        
        Returns:
            Success message with task counts
        """
        try:
            # Get tasks that require polling (considering retry state)
            tasks_to_poll = self.get_tasks_that_require_polling()
            
            processed_count = 0
            successful_count = 0
            
            for task in tasks_to_poll:
                try:
                    processed_count += 1
                    success = self._process_single_task(task)
                    if success:
                        successful_count += 1
                except Exception as e:
                    self.logger.error(f"Error processing task {task.task_id}: {e}")
                    continue
            
            result_msg = f"Processed {processed_count} tasks ({successful_count} successful, {processed_count - successful_count} failed)"
            self.logger.info(result_msg)
            return result_msg
            
        except Exception as e:
            self.logger.error(f"Error in poll_and_update_pending_tasks: {e}")
            raise TaskManagementError(f"Failed to poll pending tasks: {str(e)}")
    
    def _process_single_task(self, task: DMTask) -> bool:
        """
        Process a single task entry with retry logic
        
        Returns:
            True if successful, False if failed
        """
        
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

        LoggingManager.agent_log_entry(channel_id, "REQUEST", rpc_request.model_dump())

        # Get current attempt count for logging
        attempt_count = getattr(task, 'retry_attempt_count', 0) + 1
        self.logger.debug(f"Polling task {task_id} (attempt {attempt_count}/{self.max_retry_attempts})")
        
        try:
            # Query agent for task status
            response = self.http_client.post(agent.base_url, json=rpc_request.model_dump())
            a2a_response = a2a.GetTaskResponse(**response.json())

            LoggingManager.agent_log_entry(channel_id, "RESPONSE", a2a_response.model_dump())
            
            # Record successful attempt
            self._record_task_attempt(task, success=True)
            
            # Update task in channel to persist retry state
            self.channel_manager.update_task_in_channel(task)
            
        except Exception as e:
            self.logger.error(f"Failed polling task {task_id} (attempt {attempt_count}): {e}")
            
            # Record failed attempt
            self._record_task_attempt(task, success=False)
            
            # Update task in channel to persist retry state
            self.channel_manager.update_task_in_channel(task)
            
            return False
        
        # Handle A2A response errors
        if a2a_response.error:
            self.logger.error(f"A2A error on task {task_id}: {a2a_response.error.message}")
            
            # Remove task if not found
            if a2a_response.error.code == a2a.TaskNotFoundError().code:
                self.channel_manager.remove_task_from_channel(task)
            else:
                # Record as failed attempt for other errors
                self._record_task_attempt(task, success=False)
                self.channel_manager.update_task_in_channel(task)
            
            return False
        
        # Get updated task
        updated_task = a2a_response.result
        if not updated_task:
            self.logger.warning(f"Task {task_id} returned no result")
            self._record_task_attempt(task, success=False)
            self.channel_manager.update_task_in_channel(task)
            return False
        
        task_state = updated_task.status.state
        
        # Check if state changed
        if task_state != old_state:
            self.logger.info(f"Task {task_id} state changed: {old_state} → {task_state}")
            
            # Reset retry state on state change
            self._reset_task_retry_state(task)
            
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
            if return_url and (task_state in a2a.terminal_task_state or not task.is_in_blocking_state):
                self.message_sender.send_to_dm_channel(standard_msg)
        else:
            self.logger.debug(f"Task {task_id} state unchanged: {task_state}")
        
        return True
    
    def get_current_retry_info(self) -> dict:
        """Get current retry information from all tasks"""
        tasks_with_retries = []
        exhausted_tasks = 0
        total_blocking_tasks = 0
        
        for channel_id in self.channel_manager.list_channels():
            task = self.channel_manager.get_channel_top_task(channel_id)
            if task and task.is_in_blocking_state:
                total_blocking_tasks += 1
                
                if hasattr(task, 'retry_attempt_count') and task.retry_attempt_count > 0:
                    tasks_with_retries.append({
                        'task_id': task.task_id,
                        'channel_id': task.channel_id,
                        'attempts': task.retry_attempt_count,
                        'consecutive_failures': getattr(task, 'retry_consecutive_failures', 0),
                        'is_exhausted': getattr(task, 'retry_is_exhausted', False),
                        'next_attempt_in_seconds': (
                            (task.retry_next_attempt_time - datetime.now()).total_seconds()
                            if hasattr(task, 'retry_next_attempt_time') and task.retry_next_attempt_time
                            else 0
                        )
                    })
                    
                    if getattr(task, 'retry_is_exhausted', False):
                        exhausted_tasks += 1
        
        return {
            'total_blocking_tasks': total_blocking_tasks,
            'tasks_with_retries': len(tasks_with_retries),
            'exhausted_tasks': exhausted_tasks,
            'retry_details': tasks_with_retries
        }
    
    def poll_single_task_by_id(self, channel_id: str, task_id: str) -> dict:
        """
        Poll a specific task by channel and task ID with retry logic
        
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
        
        if not task.is_in_blocking_state:
            return {
                "task_id": task_id,
                "status": "not_polling",
                "current_state": task.state,
                "message": "Task is not in a blocking state"
            }
        
        # Check if task should be polled
        if not self._should_poll_task(task):
            retry_info = {
                "attempts": getattr(task, 'retry_attempt_count', 0),
                "max_attempts": self.max_retry_attempts,
                "is_exhausted": getattr(task, 'retry_is_exhausted', False)
            }
            
            if getattr(task, 'retry_is_exhausted', False):
                return {
                    "task_id": task_id,
                    "status": "exhausted",
                    "current_state": task.state,
                    "message": f"Task exhausted after {self.max_retry_attempts} attempts",
                    "retry_info": retry_info
                }
            else:
                next_attempt_time = getattr(task, 'retry_next_attempt_time', None)
                if next_attempt_time:
                    seconds_until_next = (next_attempt_time - datetime.now()).total_seconds()
                    return {
                        "task_id": task_id,
                        "status": "retry_backoff",
                        "current_state": task.state,
                        "message": f"Task in backoff period. Next attempt in {seconds_until_next:.1f}s",
                        "retry_info": retry_info
                    }
        
        old_state = task.state
        
        try:
            success = self._process_single_task(task)
            
            if not success:
                return {
                    "task_id": task_id,
                    "status": "failed",
                    "current_state": old_state,
                    "retry_info": {
                        "attempts": getattr(task, 'retry_attempt_count', 0),
                        "max_attempts": self.max_retry_attempts,
                        "is_exhausted": getattr(task, 'retry_is_exhausted', False)
                    }
                }
            
            # Get updated task to check if state changed
            updated_task = self.channel_manager.get_channel_top_task(channel_id)
            new_state = updated_task.state if updated_task else task.state
            
            if new_state != old_state:
                action = "stop_polling" if not updated_task.is_in_blocking_state else "continue_polling"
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
                "message": str(e),
                "retry_info": {
                    "attempts": getattr(task, 'retry_attempt_count', 0),
                    "max_attempts": self.max_retry_attempts,
                    "is_exhausted": getattr(task, 'retry_is_exhausted', False)
                }
            }
    
    async def run_polling_loop(self, poll_interval: int = 5):
        """Run the polling loop with specified interval"""
        print(f"🔄 Starting TaskPoller loop with exponential backoff (interval: {poll_interval}s)...")
        print(f"⚙️  Retry settings: max_attempts={self.max_retry_attempts}, base_delay={self.base_retry_delay}s, max_delay={self.max_retry_delay}s")
        
        self._running = True
        
        while self._running:
            tasks_to_poll = self.get_tasks_that_require_polling()
            
            if tasks_to_poll:
                print(f"📋 Found {len(tasks_to_poll)} tasks requiring polling...")
                
                for task in tasks_to_poll:
                    try:
                        attempt_count = getattr(task, 'retry_attempt_count', 0) + 1
                        success = self._process_single_task(task)
                        
                        status_icon = "✅" if success else "❌"
                        print(f"{status_icon} [{task.channel_id[:8]}:{task.task_id[:8]}] → {task.state} (attempt {attempt_count})")
                        
                    except Exception as e:
                        print(f"❌ Error processing task {task.task_id[:8]}: {e}")
            else:
                # Count tasks in backoff
                all_blocking_tasks = []
                for channel_id in self.channel_manager.list_channels():
                    task = self.channel_manager.get_channel_top_task(channel_id)
                    if task and task.is_in_blocking_state:
                        all_blocking_tasks.append(task)
                
                if all_blocking_tasks:
                    backoff_count = len([t for t in all_blocking_tasks if not self._should_poll_task(t)])
                    print(f"⏳ No tasks ready for polling ({backoff_count} in backoff)")
                else:
                    print("✅ No tasks requiring polling")
            
            # Print current retry info periodically (just for the standalone runner)
            loop_count = getattr(self, '_loop_count', 0) + 1
            self._loop_count = loop_count
            
            if loop_count % 10 == 0:  # Every 10 loops
                retry_info = self.get_current_retry_info()
                print(f"📊 Current state: {retry_info['total_blocking_tasks']} blocking tasks, {retry_info['exhausted_tasks']} exhausted")
            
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