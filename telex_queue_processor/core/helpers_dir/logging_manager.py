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
from telex_queue_processor.config.structlogging import log


class LoggingManager:
    """Manages agent logging operations"""

    def __init__(self, channel_id: str):
        try:
            base_log_path = "logs/agent-logs"
            os.makedirs(base_log_path, exist_ok=True)
            self.log_file_path = os.path.join(
                base_log_path, f"{channel_id}.txt"
            )
        except Exception as e:
            log.error("Error initializing LoggingManager", error=str(e))
            self.log_file_path = None

    @property
    def timestamp(self):
        try:
            return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        except Exception as e:
            log.error("Error getting timestamp", error=str(e))
            return datetime.datetime.now().isoformat()

    def filewrite(self, *, header: Optional[str] = "", content: str):
        try:
            if not self.log_file_path:
                log.error("No log file path available for filewrite")
                return
            with open(self.log_file_path, "a+", encoding="utf-8") as file:
                file.write(f"{self.timestamp} - {header}\n")

                if isinstance(content, str):
                    file.write(content)
                else:
                    file.write(json.dumps(content, indent=2, ensure_ascii=False))
                file.write("\n\n")
        except Exception as e:
            log.error("Error in filewrite", error=str(e))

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
        try:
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
        except Exception as e:
            log.error("Error in agent_log_entry", error=str(e))

    def http_request_log(self, *, url: str, message: Optional[str], data):
        try:
            if message:
                self.filewrite(content=message)

            self.filewrite(header=f"REQUEST - URL: {url}", content=data)
        except Exception as e:
            log.error("Error in writing log to file", error=str(e))

    def http_response_log(self, *, message: Optional[str], data):
        try:
            if message:
                self.filewrite(content=message)

            self.filewrite(header="RESPONSE", content=data)
        except Exception as e:
            log.error("Error in writing log to file", error=str(e))

    def centrifugo_connection_log(self, *, is_connected: bool = False, disconnected: bool = False, exception: Optional[Exception] = None):
        try:
            if disconnected:
                self.filewrite(content="☑️ Successfully disconnected from centrifugo")
                return
            
            if is_connected:
                self.filewrite(content="✅ Successfully connected to centrifugo")
            else:
                exception_string = repr(exception) if exception else ""
                self.filewrite(content=f"❌ Failed to connect to centrifugo: {exception_string}")
        except Exception as e:
            log.error("Error in centrifugo_connection_log", error=str(e))

    def has_workflow_log(self, workflow: Workflow | None):
        try:
            if workflow:
                self.filewrite(content="Agent workflow found ✅")
            else:
                self.filewrite(content="Agent workflow not found ❌")
        except Exception as e:
            log.error("Error in has_workflow_log", error=str(e))

    def generic_log_entry(self, content: str):
        try:
            self.filewrite(content=content)
        except Exception as e:
            log.error("Error in generic_log_entry", error=str(e))

    def error_log_entry(self, content: str):
        if not content:
            return 
        
        try:
            self.filewrite(content=f"❌ Error: {content}")
        except Exception as e:
            log.error("Error in generic_log_entry", error=str(e))

    def exiting_for_some_reason(self):
        try:
            self.filewrite(content="🏃‍➡️exiting for some reason. sorry...")
        except Exception as e:
            log.error("Error in generic_log_entry", error=str(e))

    def workflow_already_completed(self):
        try:
            self.filewrite(
                content="Workflow run already completed 🙏... Trigger a new one"
            )
        except Exception as e:
            log.error("Error in generic_log_entry", error=str(e))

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
        try:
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
        except Exception as e:
            log.error("Error in workflow_log_entry", error=str(e))
