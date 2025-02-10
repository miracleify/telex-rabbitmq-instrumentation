import multiprocessing as mp
import requests
from typing import List, Dict, Any, Tuple
from telex_queue_processor.config.logger import logger
from telex_queue_processor.models.integrations import Integration
from functools import partial
import json
from concurrent.futures import ThreadPoolExecutor, as_completed
import os

def get_timeout() -> int:
    """
    Get timeout value based on environment
    """
    app_env = os.getenv("APP_ENV", "dev")

    if app_env == "dev":
        return 10
    elif app_env == "staging":
        return 5
    return 1

def fetch_json(integration: Integration, timeout: int = None) -> Tuple[Integration, Dict[str, Any]]:
    """
    Fetch JSON from a URL with error handling, returning both the integration and fetched data
    """
    if timeout is None:
        timeout = get_timeout()
        
    try:
        response = requests.get(integration.json_url, timeout=timeout)
        response.raise_for_status()
        return integration, response.json()
    except requests.RequestException as e:
        logger.error(f"Error fetching {integration.json_url}: {str(e)}")
        return integration, None
    except json.JSONDecodeError as e:
        logger.error(f"Error decoding JSON from {integration.json_url}: {str(e)}")
        return integration, None

def process_integrations(integrations: List[Integration], max_workers: int = None) -> List[Tuple[Integration, Dict]]:
    """
    Process multiple integrations in parallel while maintaining their relationships
    """
    if max_workers is None:
        max_workers = min(32, mp.cpu_count() * 4)

    max_workers = min(len(integrations), max_workers) if integrations else 1

    timeout = get_timeout()
    logger.info(f"Using timeout of {timeout} seconds based on environment")


    # Defaulting to a simple fetch when number of integrations is low (1)
    if len(integrations) == 1:
        try:
            integration = integrations[0]
            return [(integration, fetch_json(integration, timeout))]
        except Exception as e:
            logger.error(f"Exception occurred while processing {integration.json_url}: {str(e)}")
            return [(integration, None)]


    # Using a thread pool for integration count > 1
    results = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all tasks
        future_to_integration = {
            executor.submit(fetch_json, integration, timeout): integration 
            for integration in integrations
        }
        
        # Process completed tasks as they finish
        for future in as_completed(future_to_integration):
            integration = future_to_integration[future]
            try:
                integration, data = future.result()
                results.append((integration, data))
                if data is not None:
                    logger.info(f"Successfully fetched {integration.json_url}")
            except Exception as e:
                logger.error(f"Exception occurred while processing {integration.json_url}: {str(e)}")
                results.append((integration, None))

    return results