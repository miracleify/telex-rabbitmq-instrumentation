import psycopg2
from psycopg2.extras import RealDictCursor
from typing import Optional, List, Any, Dict, Tuple, Type, Union, Generator, Literal
from contextlib import contextmanager
import time

from telex_queue_processor.config.logger import logger
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.models.database import QueryResult
from sqlmodel import create_engine, Session, SQLModel
from elasticsearch8 import Elasticsearch


class DatabaseService:
    """
    Manages PostgreSQL database connections and query execution
    """

    def __init__(self, config: AppConfig):
        try:
            self.config = config
            self.engine = create_engine(config.workflows_db_url)

            self.elastic_search = Elasticsearch(
                hosts=[self.config.elastic_search_url],
                api_key=self.config.elastic_search_api_key,
            )

            logger.info("✅ DatabaseService initialized with AppConfig.")
        except Exception as e:
            logger.error(f"❌ Error initializing DatabaseService: {e}")
            raise RuntimeError(f"Invalid DB configuration: {e}")

    @contextmanager
    def get_session(self) -> Generator[Session, None, None]:
        """
        Context manager for database sessions.
        Ensures proper session lifecycle management.
        """
        session = Session(self.engine)
        try:
            yield session
            session.commit()
        except Exception as e:
            session.rollback()
            logger.error(f"❌ Database transaction failed: {e}")
            raise
        finally:
            session.close()
    
    

    def health_check(self) -> bool:
        """Check if database connection is healthy"""
        try:
            with self.get_session() as session:
                session.exec("SELECT 1")
            return True
        except Exception as e:
            logger.error(f"Database health check failed: {e}")
            return False

    def _get_connection(self):
        return psycopg2.connect(
            dbname=self.config.database_name,
            user=self.config.database_username,
            password=self.config.database_password,
            host=self.config.database_hostname,
            port=self.config.database_port,
        )

    def test_connection(self, retries: int = 3, delay_seconds: float = 1.0) -> bool:
        """Check if DB is reachable, retrying on failure."""
        for attempt in range(1, retries + 1):
            try:
                with self._get_connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute("SELECT 1")
                        if cur.fetchone()[0] == 1:
                            return True
            except Exception as e:
                logger.error(f"DB connection test failed on attempt {attempt}: {e}")
                if attempt < retries:
                    time.sleep(delay_seconds)
                else:
                    return False

        return False

    def create_tables(self, ddl_statements: List[str]) -> None:
        """Create DB tables if they do not exist"""
        try:
            with self._get_connection() as conn:
                with conn.cursor() as cur:
                    for ddl in ddl_statements:
                        cur.execute(ddl)
                    conn.commit()
            logger.info("✅ All tables created.")
        except Exception as e:
            logger.error(f"❌ Table creation failed: {e}")

    def insert_row(self, query: str, params: Tuple[Any, ...]) -> bool:
        try:
            with self._get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query, params)
                    conn.commit()
            return True
        except Exception as e:
            logger.error(f"Insert failed: {e}")
            return False

    def update_row(self, query: str, params: Tuple[Any, ...]) -> bool:
        try:
            with self._get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query, params)
                    conn.commit()
            return True
        except Exception as e:
            logger.error(f"Update failed: {e}")
            return False

    def delete_row(self, query: str, params: Tuple[Any, ...]) -> bool:
        try:
            with self._get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query, params)
                    conn.commit()
            return True
        except Exception as e:
            logger.error(f"Delete failed: {e}")
            return False

    def fetch_single_row(
        self,
        query: str,
        model_class: Optional[Type[QueryResult]] = None,
        params: Optional[Tuple[Any, ...]] = None,
        return_error: bool = False,
    ) -> Union[
        Optional[Union[QueryResult, Dict[str, Any]]],
        Tuple[Optional[Union[QueryResult, Dict[str, Any]]], Optional[Exception]]
    ]:
        try:
            with self._get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    cur.execute(query, params)
                    row = cur.fetchone()
                    if not row:
                        result = {}
                    else:
                        result = model_class(**row) if model_class else row
                    
                    return (result, None) if return_error else result
        except Exception as e:
            logger.error(f"Fetch single row failed: {e}")
            return (None, e) if return_error else None

    def fetch_rows(
        self,
        query: str,
        model_class: Type[QueryResult],
        params: Optional[Tuple[Any, ...]] = None,
        return_count: bool = False,
    ) -> Union[List[QueryResult], Tuple[List[QueryResult], int]]:
        try:
            with self._get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    cur.execute(query, params)
                    rows = cur.fetchall()
                    results = [model_class(**row) for row in rows]
                    return (results, len(results)) if return_count else results
        except Exception as e:
            logger.error(f"Fetch rows failed: {e}")
            return ([], 0) if return_count else []

    def fetch_rows_for_multiple_ids(
        self,
        base_query: str,
        ids: List[str],
        model_class: Optional[Type[QueryResult]] = None,
    ) -> List[Union[QueryResult, Dict[str, Any]]]:
        if not ids:
            return []

        placeholders = ", ".join(["%s"] * len(ids))
        final_query = base_query.format(placeholders=placeholders)

        try:
            with self._get_connection() as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    cur.execute(final_query, tuple(ids))
                    rows = cur.fetchall()
                    if model_class:
                        return [model_class(**row) for row in rows]
                    return rows
        except Exception as e:
            logger.error(f"Fetch rows for multiple IDs failed: {e}")
            return []

    def get_last_n_messages(
        self,
        *,
        channel_id: str,
        source_type: Literal["messages", "threads"],
        limit: int | None = None,
        order="desc",
    ) -> list[dict[str, Any]]:
        if not limit: 
            limit = self.config.dm_chat_history_length

        if source_type == "messages":
            index = "messages"
            sort_field = "created_at"
        elif source_type == "threads":
            index = "threads"
            # sort_field = "last_reply" # not sure why we used this
            sort_field = "created_at"
        else:
            raise ValueError(f"Unknown type: {source_type}")

        resp = self.elastic_search.search(
            index=index,
            body={
                "size": limit,
                "query": {"term": {"channels_id.keyword": channel_id}},
                "sort": [{sort_field: {"order": order}}],
            },
        )

        try:        
            hits = resp.get("hits", {}).get("hits", [])
            if not isinstance(hits, list):
                raise RuntimeError("Unexpected ElasticSearch response format")

            hits.reverse()
            return hits
        except:
            return []


if __name__ == "__main__":
    from telex_queue_processor.config.app_config import config
    db_service = DatabaseService(config)

    last_n_messages = db_service.get_last_n_messages(channel_id="019a4115-120f-7a91-920d-b5ae6a158083", source_type="threads")

    import json
    print(json.dumps(last_n_messages, indent=2))
