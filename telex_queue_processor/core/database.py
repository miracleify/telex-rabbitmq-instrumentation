import os
from typing import Optional, List, Any, Dict, Tuple, Type, Union
import psycopg2
from dotenv import load_dotenv
from pydantic import SecretStr
from telex_queue_processor.config.logger import logger
from telex_queue_processor.models.database import DatabaseConfig, QueryResult
from telex_queue_processor.queries.integrations import fetch_integration_by_channel_id


def get_db_config() -> DatabaseConfig:
    """Create DatabaseConfig from environment variables"""
    load_dotenv()
    return DatabaseConfig(
        hostname=os.getenv('DB_HOSTNAME', ''),
        database=os.getenv('DB_DATABASE', ''),
        username=os.getenv('DB_USERNAME', ''),
        password=SecretStr(os.getenv('DB_PASSWORD', '')),
        port=int(os.getenv('DB_PORT', 5432))
    )


def get_connection_params(config: DatabaseConfig) -> Dict[str, Any]:
    """Get connection parameters as a dictionary"""
    return {
        'host': config.hostname,
        'database': config.database,
        'user': config.username,
        'password': config.password.get_secret_value(),
        'port': config.port
    }


def fetch_single_row(
    query: str,
    model_class: Optional[Type[QueryResult]] = None,
    params: Optional[Tuple[Any, ...]] = None,
    config=get_db_config()
) -> Optional[Union[QueryResult, Dict[str, Any]]]:
    """Fetch a single row and return it as a pydantic model if provided"""

    try:
        with psycopg2.connect(**get_connection_params(config)) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, params)
                row = cursor.fetchone()

                if row is None:
                    return dict()

                colnames = [desc[0] for desc in cursor.description]
                row_dict = dict(zip(colnames, row))

                return model_class(**row_dict) if model_class else row_dict

    except Exception as error:
        logger.error(f"Database Query Error: {error}")
        return None


def fetch_rows(
    query: str,
    model_class: Type[QueryResult],
    params: Optional[Tuple[Any, ...]] = None,
    return_count: bool = False,
    config=get_db_config()
) -> Union[List[QueryResult], Tuple[List[QueryResult], int]]:
    """Fetch rows and return them as Pydantic models"""

    try:
        with psycopg2.connect(**get_connection_params(config)) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query, params)
                rows = cursor.fetchall()
                colnames = [desc[0] for desc in cursor.description]

                results = [
                    model_class(**dict(zip(colnames, row)))
                    for row in rows
                ]

                return (results, len(results)) if return_count else results

    except Exception as error:
        logger.error(f"Database Query Error: {error}")
        return ([], 0) if return_count else []


# Example usage:
if __name__ == "__main__":
    from telex_queue_processor.models.database import User
    from telex_queue_processor.models.integrations import Integration

    users: List[User] = fetch_rows(
        "SELECT * FROM users LIMIT 1",
        User
    )
    print([user.model_dump() for user in users])

    # return the first user's email
    first_user_email = fetch_single_row(
        """
        SELECT email FROM "users" LIMIT 1
        """
    )
    print(first_user_email)

    # none existent field
    fake_user_email = fetch_single_row(
        """
        SELECT email FROM "users" WHERE name='bowser-faker-which-cant-possibly-exist-383782' LIMIT 1
        """
    )
    print(fake_user_email)

    integrations = fetch_rows(
        query=fetch_integration_by_channel_id,
        model_class=Integration,
        params=("%82b2dd86f08e%",
                "0195e84e-193c-7e62-a585-0cb3a5aa5035")
    )

    print(integrations)
