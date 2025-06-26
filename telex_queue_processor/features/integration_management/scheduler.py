"""
Integration Scheduler
Executes scheduled integrations at their due times
"""

import json
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, wait
from cronsim import CronSim

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import IntegrationError
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.config.utils import get_return_url


class IntegrationScheduler:
    """Executes scheduled integrations"""
    
    def __init__(self, redis_client, http_client, config, logger):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
    
    def execute_due_integrations(self) -> int:
        """
        Execute integrations that are due for execution
        
        Returns:
            Number of integrations executed
        """
        try:
            current_time = datetime.now().timestamp()
            
            # Get all integrations that need to be executed up to current time
            due_integrations = self.redis_client.zrangebyscore(
                redis_keys.integration_schedule,
                "-inf",  # Start from beginning
                current_time,  # Up to current time
            )
            
            if not due_integrations:
                self.logger.info("No integrations due for execution")
                return 0
            
            self.logger.info(f"Executing {len(due_integrations)} due integrations")
            
            # Execute integrations in parallel
            with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
                futures = {
                    executor.submit(self._execute_single_integration, i, due_integrations[i]): i
                    for i in range(len(due_integrations))
                }
                wait(futures)
            
            return len(due_integrations)
            
        except Exception as e:
            self.logger.error(f"Error executing due integrations: {e}")
            raise IntegrationError(f"Failed to execute due integrations: {str(e)}")
    
    def _execute_single_integration(self, index: int, integration_json: str) -> bool:
        """Execute a single integration"""
        try:
            integration_data = json.loads(integration_json)
            tick_url = integration_data.get("tick_url")
            
            if not tick_url:
                self.logger.warning(f"No tick_url for integration: {integration_data.get('channel_id')}")
                return False
            
            self.logger.info(f"Executing integration with tick_url: {tick_url}")
            
            # Prepare request payload
            channel_id = integration_data["channel_id"]
            payload = {
                "channel_id": channel_id,
                "return_url": get_return_url(self.config.app_env, channel_id),
                "settings": integration_data["settings"],
            }
            
            try:
                # Execute the integration
                response = self.http_client.post(
                    tick_url,
                    headers={"Content-Type": "application/json"},
                    json=payload,
                )
                
                if response.ok:
                    self.logger.info(f"Successfully executed integration: {channel_id}")
                else:
                    self.logger.error(f"Integration execution failed: {response.status_code} - {response.text}")
                
            except Exception as e:
                self.logger.error(f"Exception executing integration {tick_url}: {e}")
                return False
            
            # Update next execution time
            self._update_next_execution(integration_data, integration_json)
            
            return True
            
        except json.JSONDecodeError as e:
            self.logger.error(f"Invalid JSON in integration data: {e}")
            # Remove invalid entry
            self.redis_client.zrem(redis_keys.integration_schedule, integration_json)
            return False
        except Exception as e:
            self.logger.error(f"Error executing integration {index}: {e}")
            return False
    
    def _update_next_execution(self, integration_data: dict, integration_json: str):
        """Update the next execution time for an integration"""
        try:
            interval = integration_data.get("interval")
            
            if not interval:
                # Remove from schedule if no interval
                self.redis_client.zrem(redis_keys.integration_schedule, integration_json)
                return
            
            # Calculate next execution
            current_dt = datetime.now()
            next_execution = next(CronSim(interval, current_dt), None)
            
            if next_execution:
                # Update integration data
                integration_data["next_execution"] = next_execution.isoformat()
                
                # Remove old entry and add new one
                self.redis_client.zrem(redis_keys.integration_schedule, integration_json)
                
                # Note: In the original code, refetch is already handling this
                # So we might not need to re-add here to avoid duplicates
                # self.redis_client.zadd(
                #     redis_keys.integration_schedule,
                #     {json.dumps(integration_data): next_execution.timestamp()}
                # )
                
                self.logger.debug(f"Updated next execution for {integration_data['channel_id']}: {next_execution}")
            else:
                # Remove from schedule if can't calculate next execution
                self.redis_client.zrem(redis_keys.integration_schedule, integration_json)
                
        except Exception as e:
            self.logger.error(f"Error updating next execution: {e}")
            # Remove problematic entry
            self.redis_client.zrem(redis_keys.integration_schedule, integration_json)