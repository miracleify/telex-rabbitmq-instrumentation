# telex_queue_processor/features/agent_communication/orchestrator_executor_service.py
from typing import Any
from uuid import uuid4
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.core.helpers import ResponseManager, URLManager
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.config.decorators import safe_execution
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.models.orchestrator import Workflow, StepExecution
from telex_queue_processor.queries.integrations import fetch_api_key_from_agent_id


class OrchestratorExecutorService:
    def __init__(
        self,
        http_client: HttpClient,
        db_service: DatabaseService,
        response_manager: ResponseManager,
        config: AppConfig,
        logger,
    ):
        self.http_client = http_client
        self.db_service = db_service
        self.response_manager = response_manager
        self.config = config
        self.logger = logger

    def extract_to_a2a_parts(
        self, standard_msg: TelexStandardFormatModel
    ) -> list[a2a.Part]:
        text_parts = [
            a2a.TextPart(text=standard_msg.message),
        ]

        file_parts = [
            a2a.FilePart(
                file=a2a.FileContent(
                    uri=str(part.file_link),
                    name=part.file_name,
                    mimeType=part.file_type,
                )
            )
            for part in standard_msg.media
        ]

        return text_parts + file_parts

    @safe_execution
    def execute_workflow(
        self, execution_id: str, workflow: dict[str, Any], standard_msg: dict[str, Any]
    ) -> str:
        workflow: Workflow = Workflow.model_validate(workflow)
        standard_msg: TelexStandardFormatModel = (
            TelexStandardFormatModel.model_validate(standard_msg)
        )

        agents = workflow.agents
        parts = self.extract_to_a2a_parts(standard_msg)

        a2a_msg = a2a.Message(
            role="user",
            messageId=standard_msg.id or uuid4().hex,
            parts=parts,
        )

        webhook_url = URLManager.get_webhook_url(self.config.app_env, standard_msg.channel_id)



        send_msg_obj = a2a.SendMessageRequest(
            params=a2a.MessageSendParams(
                message=a2a_msg,
                configuration=a2a.MessageSendConfiguration(
                    acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
                    pushNotificationConfig=a2a.PushNotificationConfig(
                        url=webhook_url,
                        authentication=a2a.PushNotificationAuthenticationInfo(
                            credentials="",
                            schemes=["TelexApiKey"]
                        )
                    )
                ),
            )
        )

        for agent in agents:
            api_key_fetch = self.db_service.fetch_single_row(fetch_api_key_from_agent_id, params=(agent.id,))
            send_msg_obj.params.configuration.pushNotificationConfig.authentication.credentials = api_key_fetch["api_key"]

            res = self.http_client.post(agent.url, json=send_msg_obj.model_dump())

            if res.ok:
                a2a_response = a2a.SendMessageResponse.model_validate(res.json())

                if a2a_response.result:
                    standard_msg = (
                        self.response_manager.preload_standard_msg_with_a2a_parts(
                            response=a2a_response.result, standard_msg=standard_msg, reset_existing_content=True
                        )
                    )

                self.response_manager.message_sender.send_to_telex_channel_v2(
                    standard_msg, agent
                )

        return "[Executor]: Completed workflow execution"
