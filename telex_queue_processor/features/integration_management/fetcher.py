"""
Integration Fetcher
Fetches and processes integration data from various sources
"""

import json
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, wait
from typing import List, Optional, Tuple
from cronsim import CronSim

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import (
    IntegrationError,
    IntegrationFetchError,
)
from telex_queue_processor.models.integrations import Integration
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.services.parallel_processing import ParallelProcessing
import telex_queue_processor.queries.integrations as queries


class IntegrationFetcher:
    """Fetches integration data and processes it"""

    def __init__(
        self,
        redis_client,
        db_service,
        config,
        logger,
        parallel_processing_service: ParallelProcessing,
    ):
        self.redis_client = redis_client
        self.config = config
        self.logger = logger
        self.db_service = db_service
        self.parallel_processing_service = parallel_processing_service

    def fetch_and_process_integrations(
        self, limit: Optional[int] = None
    ) -> Tuple[List[dict], int]:
        """
        Fetch integrations from database and process them

        Args:
            limit: Optional limit on number of integrations to fetch

        Returns:
            Tuple of (processed_integrations, count)
        """
        try:
            # Fetch integrations from database
            rows = self._fetch_integration_rows(limit)

            if not rows:
                self.logger.info("No integrations found to process")
                return [], 0

            # Complete integration fetch in parallel
            integration_results = (
                self.parallel_processing_service.complete_integration_fetch_in_parallel(
                    rows
                )
            )

            # Process integrations for interval scheduling
            processed_integrations = []
            current_time = datetime.now()

            # Get existing Redis entries for comparison
            active_channel_ids = set()
            existing_entries = self.redis_client.zrange(
                redis_keys.integration_schedule, 0, -1
            )
            existing_entries_map = self._build_existing_entries_map(existing_entries)

            # Process each integration
            with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
                futures = {
                    executor.submit(
                        self._process_single_integration,
                        i,
                        integration_results[i],
                        current_time,
                        active_channel_ids,
                    ): i
                    for i in range(len(integration_results))
                }
                wait(futures)

                # Collect results
                for future in futures:
                    result = future.result()
                    if result:
                        processed_integrations.append(result)

            # Clean up deactivated integrations
            self._cleanup_deactivated_integrations(
                existing_entries_map, active_channel_ids
            )

            self.logger.info(f"Processed {len(processed_integrations)} integrations")
            return processed_integrations, len(processed_integrations)

        except Exception as e:
            self.logger.error(f"Error fetching and processing integrations: {e}")
            raise IntegrationFetchError(f"Failed to fetch integrations: {str(e)}")

    def _fetch_integration_rows(self, limit: Optional[int] = None) -> List[Integration]:
        """Fetch integration rows from database"""
        if limit:
            rows = self.db_service.fetch_rows(
                query=queries.fetch_interval_integrations_with_limit,
                params=(limit,),
                model_class=Integration,
            )
        else:
            rows = self.db_service.fetch_rows(
                query=queries.fetch_interval_integrations, model_class=Integration
            )

        return rows

    def _build_existing_entries_map(self, existing_entries: List[str]) -> dict:
        """Build a map of existing Redis entries"""
        existing_entries_map = {}
        for entry in existing_entries:
            try:
                entry_data = json.loads(entry)
                existing_entries_map[entry_data.get("channel_id")] = entry
            except json.JSONDecodeError:
                self.logger.warning(f"Invalid JSON in existing entry: {entry}")
                continue

        return existing_entries_map

    def _process_single_integration(
        self,
        index: int,
        integration: Integration,
        current_time: datetime,
        active_channel_ids: set,
    ) -> Optional[dict]:
        """Process a single integration"""
        try:
            channel_id = integration.channel_id
            settings = integration.settings

            if not channel_id or not settings:
                return None

            active_channel_ids.add(channel_id)

            # Extract interval from settings
            interval = next(
                (
                    item.get("default")
                    for item in settings
                    if item.get("label") == "interval"
                ),
                None,
            )

            if not interval:
                return None

            try:
                # Calculate next execution time
                next_execution = next(CronSim(interval, current_time))
            except Exception as e:
                self.logger.error(f"Invalid cron schedule {interval}: {e}")
                return None

            # Create integration data
            integration_data = {
                "channel_id": integration.channel_id,
                "target_url": integration.target_url,
                "tick_url": integration.tick_url,
                "interval": interval,
                "next_execution": (
                    next_execution.isoformat() if next_execution else None
                ),
                "settings": settings,
            }

            # Add to Redis schedule
            if next_execution:
                self.redis_client.zadd(
                    redis_keys.integration_schedule,
                    {json.dumps(integration_data): next_execution.timestamp()},
                )

            return integration_data

        except Exception as e:
            self.logger.error(f"Error processing integration {index}: {e}")
            return None

    def _cleanup_deactivated_integrations(
        self, existing_entries_map: dict, active_channel_ids: set
    ):
        """Remove deactivated integrations from Redis"""
        for chan_id in existing_entries_map.keys():
            if chan_id not in active_channel_ids:
                self.redis_client.zrem(
                    redis_keys.integration_schedule, existing_entries_map[chan_id]
                )
                self.logger.info(
                    f"Removed deactivated integration for channel: {chan_id}"
                )
