import os
import json
import datetime
from typing import Optional, Any, Literal
from pydantic import BaseModel
from telex_queue_processor.models.integrations import (
    Integration,
)
from telex_queue_processor.models.orchestrator import Agent
from telex_queue_processor.core.helpers_dir.helper_types import BaseContext
from telex_queue_processor.models.orchestrator import Workflow
class LoggingManager:
    """Manages agent logging operations"""

    def __init__(self, context: BaseContext):
        self.context = context
        base_log_path = "logs/agent-logs"
        os.makedirs(base_log_path, exist_ok=True)
        self.log_file_path = os.path.join(base_log_path, f"{context.channel_id}.txt")

    @property
    def timestamp(self):
        return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def filewrite(self, *, header:Optional[str] = "", content: str):
        with open(self.log_file_path, "a+", encoding="utf-8") as file:
            file.write(f"{self.timestamp} - {header}\n")

            if isinstance(content, str):
                file.write(content)
            else:
                file.write(json.dumps(content, indent=2, ensure_ascii=False))
            file.write("\n\n")

    @staticmethod
    def agent_log_entry(
        channel_id: str, label: str, data: Any, agent: Optional[Integration] = None
    ):
        """
        Create log entry for agent operations

        Args:
            channel_id: Channel ID for the log
            label: Label for the log entry
            data: Data to log
        """
        base_log_path = "logs/agent-logs"
        os.makedirs(base_log_path, exist_ok=True)
        log_file_path = os.path.join(base_log_path, f"{channel_id}.txt")

        timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with open(log_file_path, "a+", encoding="utf-8") as file:
            file.write(f"========== {label} ({timestamp}) ==========\n")
            if agent:
                file.write(agent.base_url)

            if isinstance(data, str):
                file.write(data)
            else:
                file.write(json.dumps(data, indent=2, ensure_ascii=False))
            file.write("\n\n")

    def http_request_log(self, data):
        self.filewrite(header="REQUEST", content=data)

    def centrifugo_connection_log(self, is_connected: bool):
        if is_connected:
            self.filewrite(content="Successfully connected to centrifugo ✅")
        else:
            self.filewrite(content="Failed to connect to centrifugo ❌")

    def has_workflow_log(self, workflow: Workflow | None):
        if workflow:
            self.filewrite(content="Agent workflow found ✅")
        else:
            self.filewrite(content="Agent workflow not found ❌")

    def generic_log_entry(self, content:str):
        self.filewrite(content=content)

    @staticmethod
    def workflow_log_entry(
        channel_id: str,
        execution_id: str,
        label: Literal[
            "initiation", "request", "immediate response", "webhook response"
        ],
        agent: Optional[Agent] = None,
        data: Optional[Any] = None,
    ):
        """
        Create log entry for workflow
        """

        base_log_path = "logs/workflow-logs"
        os.makedirs(base_log_path, exist_ok=True)
        log_file_path = os.path.join(base_log_path, f"{channel_id}.txt")

        timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        with open(log_file_path, "a+", encoding="utf-8") as file:
            file.write(f"========== {label.upper()} - ({timestamp}) ==========\n")
            file.write(f"== Exection ID: {execution_id} ==\n")

            if agent:
                file.write(f"== {agent.name} - {agent.url} - ({agent.id}) ==\n")

            if isinstance(data, str):
                file.write(data)
            elif isinstance(data, BaseModel):
                file.write(data.model_dump_json(indent=4))
            else:
                file.write(json.dumps(data, indent=2, ensure_ascii=False))
            file.write("\n\n")
