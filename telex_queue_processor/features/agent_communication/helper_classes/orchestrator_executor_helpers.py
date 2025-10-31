# telex_queue_processor/features/agent_communication/orchestrator_executor_service.py
from typing import Any, Optional
from dataclasses import dataclass, field
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.core.helpers import (
    ResponseManager,
)
from telex_queue_processor.services.http_client import HttpClient
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.models.orchestrator import (
    Workflow,
    WorkflowNode,
)
from telex_queue_processor.models.workflow_tree import WorkflowTree
from telex_queue_processor.services.pika_service import PikaService
from telex_queue_processor.services.llm_service import LLMService
from telex_queue_processor.services.redis import RedisService
from telex_queue_processor.services.centrifuge_service import CentrifugeService
from ....services.mcp_service import MCPClient


@dataclass
class WorkflowExecutionContext:
    """Shared context object passed between workflow execution components"""

    # Services
    http_client: HttpClient
    db_service: DatabaseService
    redis_service: RedisService
    response_manager: ResponseManager
    llm_service: LLMService
    pika_service: PikaService
    centrifuge_service: Optional[CentrifugeService]
    mcp_client: MCPClient
    config: AppConfig
    logger: Any

    # Execution state
    execution_id: str
    workflow: Workflow
    standard_msg: TelexStandardFormatModel
    history_list: list[dict[str, Any]]
    workflow_tree: WorkflowTree
    current_node: WorkflowNode
    a2a_task_id: str
    skill_output: str = ""
    channel_id: Optional[str] = None
    previous_node: Optional[WorkflowNode] = None
    should_exit: bool = False
    node_outputs: dict[str, Any] = field(default_factory=dict)
