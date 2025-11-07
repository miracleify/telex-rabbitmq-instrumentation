"""
Direct Message Processor
Handles processing of direct messages to agents
"""

import asyncio
import textwrap
import json
from uuid import uuid4
from bs4 import BeautifulSoup
from redis import Redis
from typing import Dict, Any, Optional, Tuple, Union

from pydantic import ValidationError
from pydantic_ai import Agent as PydanticAgent, StructuredDict, RunContext
from genkit.ai import Genkit
from genkit.plugins.google_genai import GoogleAI
from pydantic_ai.common_tools.duckduckgo import duckduckgo_search_tool

from telex_queue_processor.core.types.llm_types import HistoryList
from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import (
    MessageProcessingError,
    AgentNotFoundError,
)
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
    DMTask,
    Integration,
    TelexAgent,
)
from telex_queue_processor.utils.string_utils import strip_markdown_fences
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.core.helpers_dir.helper_types import DMContext
from telex_queue_processor.models import a2a
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.services.http_client import HttpClient
import telex_queue_processor.queries.integrations as queries
from telex_queue_processor.core.helpers import (
    IntegrationManager,
    MessageSender,
    ChannelManager,
    URLManager,
)
from telex_queue_processor.core.helpers_dir.logging_manager import LoggingManager
from telex_queue_processor.services.llm_service import LLMService
from telex_queue_processor.services.centrifuge_service import CentrifugeService

from telex_queue_processor.core.helpers_dir.task_manager import TaskManager
from telex_queue_processor.core.helpers_dir.debug_manager import DebugManager
from telex_queue_processor.core.helpers_dir.response_manager import ResponseManager
from telex_queue_processor.core.types.llm_types import InputStructure, ShouldRunWorkflow
from telex_queue_processor.features.agent_communication.orchestrator_service import (
    OrchestratorService,
)
from telex_queue_processor.models.workflow_tree import WorkflowTree
from telex_queue_processor.core.types.llm_types import (
    OpenAIConversationStructure as Convo,
)
from telex_queue_processor.core.helpers_dir.error_handlers import ErrorHandler

class DMProcessor:
    """Processes direct messages to agents"""

    def __init__(
        self,
        *,
        redis_client: Redis,
        db_service: DatabaseService,
        http_client: HttpClient,
        centrifuge_service: CentrifugeService,
        channel_manager: ChannelManager,
        llm_service: LLMService,
        orchestrator_service: OrchestratorService,
        integration_manager: IntegrationManager,
        config: AppConfig,
        logger,
    ):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.centrifuge_service = centrifuge_service

        self.llm_service = llm_service

        self.error_handler = ErrorHandler()

        self.integration_manager = integration_manager
        self.message_sender = MessageSender(
            http_client=http_client, config=config, logger=logger
        )
        self.orchestrator_service = orchestrator_service
        self.task_manager = TaskManager(
            redis_client=redis_client,
            channel_manager=channel_manager,
            message_sender=self.message_sender,
        )
        self.debug_manager = DebugManager(
            redis_client=redis_client,
            channel_manager=channel_manager,
            message_sender=self.message_sender,
        )
        self.response_manager = ResponseManager(
            redis_client=redis_client,
            db_service=db_service,
            config=self.config,
            logger=logger,
        )
        self.db_service = db_service

        self.flow_logger = None

    async def process_direct_message(self, data: Dict[str, Any]) -> str:
        """
        Process a direct message to an agent

        Args:
            data: DM data containing channel_id, agent_id, message_content, etc.

        Returns:
            Success message
        """
        try:
            dm_context = self._create_dm_context(data)
            self.flow_logger = LoggingManager(dm_context.channel_id)

            self._set_as_dm_channel(dm_context)
            self._attach_agent_to_context(dm_context)

            await self._handle_chat_completion(dm_context)

        except Exception as e:
            self.logger.error(f"Error processing direct message: {e}")
            dm_context.set_message("sorry, I could not process your request, try again.")
            self.message_sender.send_to_dm_channel(dm_context.standard_msg)

            raise MessageProcessingError(f"Failed to process direct message: {str(e)}")

    async def _stream_agent_response(
        self,
        *,
        dm_context: DMContext,
        raw_conversation: Optional[dict[str, Any]],
    ):
        centrifuge_is_connected = False

        try:
            centrifuge_is_connected = await self.centrifuge_service.connect(
                dm_context.channel_id
            )
        except Exception as e:
            log.error(f"Failed to connect to Centrifugo: {repr(e)}")
            self.flow_logger.centrifugo_connection_log(is_connected=centrifuge_is_connected, exception=e)

        self.flow_logger.centrifugo_connection_log(is_connected=centrifuge_is_connected)

        thread_id = str(uuid4())

        has_workflow = dm_context.agent.workflow
        self.flow_logger.has_workflow_log(has_workflow)

        history_list = self.llm_service.elastic_output_to_openai_format(
            raw_conversation
        )

        history_list.append({"role": "user", "content": dm_context.message_text})

        should_run, should_run_reason = await self._check_should_run(
            has_workflow=has_workflow, history_list=history_list, dm_context=dm_context
        )

        self.flow_logger.generic_log_entry(f"Will the workflow run: {should_run}")

        streaming_succeeded = False
        subscription_lost = False

        if dm_context.agent.validation_failed_for_workflow:
            self.flow_logger.error_log_entry(dm_context.agent.validation_errors)
            should_run_reason = should_run_reason + '\n<p style="color:tomato">System message: Validation failed for your workflow. Check the agent logs and fix.</p>'

        try:
            log.info("now streaming from agent")
            chunk_size = 5
            for i in range(0, len(should_run_reason), chunk_size):
                chunk = should_run_reason[i : i + chunk_size]
                dm_context.set_message(chunk)

                sub = self.centrifuge_service.subscriptions.get(dm_context.channel_id)
                if not sub:
                    subscription_lost = True
                    self.flow_logger.error_log_entry("Unfortunately, the subscription was lost for this channel")
                    log.error(f"Subscription lost for channel {dm_context.channel_id}")
                    break

                await self.centrifuge_service.send_dm_message(
                    dm_context.standard_msg, thread_id=thread_id
                )
                await asyncio.sleep(0.05)

            streaming_succeeded = True if not(subscription_lost) else False
            log.info("Streaming completed successfully")
        
        except Exception as e:
            self.flow_logger.error_log_entry(f"Error while streaming")
            log.error(f"An error occured while streaming: {repr(e)}")
        finally:
            if streaming_succeeded:
                self.flow_logger.generic_log_entry(f"✅ Successfully streamed all of the message")
                await asyncio.sleep(0.1)
                
            await self.centrifuge_service.disconnect()
            self.flow_logger.centrifugo_connection_log(disconnected=True)

        if should_run:
            self.flow_logger.generic_log_entry("Now registering workflow run")

            try:
                execution_id = await self.orchestrator_service.register_workflow(
                    validated_workflow=dm_context.agent.workflow,
                    standard_msg=dm_context.standard_msg,
                    message_history=history_list,
                )
                self.flow_logger.generic_log_entry(f"Successfully registered workflow run with execution id: {execution_id}")
            except Exception as e:
                log.error("Failed to register workflow run")
                self.flow_logger.error_log_entry(f"Failed to register workflow run: {repr(e)}")

        dm_context.set_message(should_run_reason)
        dm_context.set_thread_id(thread_id)
        self.message_sender.send_to_dm_channel(dm_context.standard_msg)

    async def _check_should_run(
        self, has_workflow: bool, history_list: list, dm_context: DMContext
    ) -> Tuple[bool, str]:
        """Check if workflow should run using function calling"""
        
        # If no workflow exists, just generate a normal response
        if not has_workflow:
            log.info("Agent has no workflow — generating response from system prompt.")
            try:
                chat_response = self.llm_service.openai_client.responses.create(
                    model=self.config.openai_function_calls_model,
                    instructions=dm_context.agent.system_prompt,
                    input=history_list,
                )
                if chat_response.output:
                    response_text = chat_response.output[0].content[0].text
                    return False, response_text
            except Exception as e:
                log.error(f"Failed to generate normal response: {e}")
                return False, "I'm sorry, I couldn't process your message."
        
        # Get the workflow tool definition
        tools = self._get_workflow_tool(dm_context)

        try:
            response = self.llm_service.openai_client.responses.create(
                model=self.config.openai_function_calls_model,
                instructions=dm_context.agent.system_prompt,
                input=history_list,
                tools=tools,
            )

            if not response.output:
                return False, "I'm sorry, I couldn't process your message."
            
            output = response.output[0]

            # Check if the model called the function
            if hasattr(output, 'type') and output.type == 'function_call':
                args = json.loads(output.arguments)
                should_run = args.get('should_run', False)
                accompanying_response = args.get('accompanying_response', "")
                regular_response = args.get('regular_response', "")
                
                log.info("Function call detected", should_run=should_run, args=args)
                
                return should_run, accompanying_response or regular_response
            
            # Regular text response - no function call
            elif hasattr(output, 'content') and output.content:
                log.info("no function call detected")
                response_text = output.content[0].text
                return False, response_text
                
        except Exception as e:
            log.error(f"Error checking workflow: {e}")

        
        return False, "I'm sorry, I couldn't process your message."

    def _get_workflow_tool(self, dm_context: DMContext):
        """Generate the workflow tool definition"""
        workflow_name = dm_context.agent.workflow.name or "workflow"
        workflow_description = dm_context.agent.workflow.description or ""
        long_workflow_description = dm_context.agent.workflow.long_description or ""

        full_description = f"""{workflow_name}

        {workflow_description}

        ============LONG DESCRIPTION============
        {long_workflow_description}
        """
        
        tools = [
            {
                "type": "function",
                "name": "run_workflow",
                "description": full_description,
                "parameters": {
                    "type": "object",
                    "properties": {
                        "should_run": {
                            "type": "boolean",
                            "description": "Whether to execute the workflow",
                        },
                        "accompanying_response": {
                            "type": "string",
                            "description": "What to say while the workflow is executing. empty string if the workflow is not meant to run.",
                        },
                        "regular_response": {
                            "type": "string",
                            "description": "A regular response to return if you require more input or if a workflow does not need to be executed. empty string if the workflow is going to run."
                        }
                    },
                    "required": ["should_run", "accompanying_response"],
                },
            }
        ]
        
        return tools

    async def _handle_chat_completion(self, dm_context: DMContext):
        last_n_msgs = self.db_service.get_last_n_messages(
            channel_id=dm_context.channel_id, source_type="threads", limit=self.config.dm_chat_history_length
        )

        await self._stream_agent_response(
            dm_context=dm_context,
            raw_conversation=last_n_msgs,
        )

    def _set_as_dm_channel(self, dm_context: DMContext):
        self.redis_client.sadd(
            redis_keys.direct_message_channels, dm_context.channel_id
        )

    def _attach_agent_to_context(self, context: DMContext):
        """Fetch agent details from database"""
        query = queries.fetch_telex_agent_by_agent_and_org_id
        params = (context.agent_id, context.org_id)
        fetched_agent, error = self.db_service.fetch_single_row(
            query=query,
            model_class=TelexAgent,
            params=params,
            return_error=True,
        )
        
        if error:
            error_msg = f"Failed to fetch or load agent {context.agent_id} for org {context.org_id}"
            self.flow_logger.error_log_entry(error_msg)
            if isinstance(error, ValidationError):
                human_readable_error = self.error_handler.convert_validation_error_to_human_readable(error)
                # Log validation details for debugging
                self.flow_logger.generic_log_entry(human_readable_error)
            else:
                self.flow_logger.generic_log_entry(repr(error))
            log.error(f"No agent found for agent_id: {context.agent_id} and org_id: {context.org_id}")
        
        if not fetched_agent:
            self.flow_logger.error_log_entry(
                f"Your agent with id: {context.agent_id} was not found in the organisation: {context.org_id}"
            )
            raise AgentNotFoundError(
                f"No agent found for agent_id: {context.agent_id} and org_id: {context.org_id}"
            )
        
        context.agent = fetched_agent
        if context.standard_msg and fetched_agent:
            context.standard_msg.agent_id = fetched_agent.id
            context.standard_msg.agent_name = fetched_agent.name
            context.standard_msg.avatar_url = fetched_agent.avatar_url

    def _create_dm_context(self, data: Dict[str, Any]) -> DMContext:
        """Create DM context from incoming data"""
        channel_id = data.get("channel_id")
        agent_id = data.get("agent_id")
        org_id = data.get("org_id")
        return_url = data.get("return_url")

        if not channel_id or not agent_id:
            raise MessageProcessingError(
                "Missing required fields: channel_id or agent_id"
            )

        # Create standard message format
        standard_msg = TelexStandardFormatModel(**data.get("message_content", {}))
        standard_msg.org_id = org_id
        standard_msg.is_dm = True

        soup = BeautifulSoup(standard_msg.message, "html.parser")
        message_text = soup.get_text()
        standard_msg.message = ""

        return DMContext(
            message_text=message_text,
            channel_id=channel_id,
            agent_id=agent_id,
            org_id=org_id,
            return_url=return_url,
            standard_msg=standard_msg,
            tasks_key=redis_keys.channel_tasks_prefix + channel_id,
            dm_meta_key=redis_keys.channel_meta_prefix + channel_id,
        )

    def _create_rpc_request(self, agent: Integration, message: a2a.Message):
        is_streaming_agent = agent.capabilities.streaming
        is_streaming_agent = False  # for now prefer streaming

        if is_streaming_agent:
            return a2a.StreamMessageRequest(
                id=uuid4().hex,
                params=a2a.MessageSendParams(message=message),
            )

        return a2a.SendMessageRequest(
            id=uuid4().hex,
            params=a2a.MessageSendParams(message=message),
        )

    def _send_a2a_message_to_agent(self, dm_context: DMContext) -> str:
        """Send message to agent and handle response"""
        # Create A2A message
        message = a2a.Message(
            role="user",
            parts=[a2a.TextPart(text=dm_context.message_text)],
            messageId=uuid4().hex,
            contextId=dm_context.channel_id,
            taskId=dm_context.task_id,
            metadata={
                "telex_user_id": dm_context.standard_msg.user_id,
                "telex_channel_id": dm_context.standard_msg.channel_id,
                "org_id": dm_context.standard_msg.org_id,
            },
        )

        if len(dm_context.standard_msg.media) > 0:
            for media in dm_context.standard_msg.media:
                file_part = a2a.FilePart(
                    file=a2a.FileContent(
                        uri=str(media.file_link),
                        mimeType=media.mime_type,
                        name=media.file_name,
                    )
                )
                message.parts.append(file_part)

            dm_context.standard_msg.media = []

        agent = dm_context.agent
        rpc_request = self._create_rpc_request(agent, message)

        if not agent.capabilities:
            return self._handle_blocking_agent(
                dm_context=dm_context, rpc_request=rpc_request
            )

        if agent.capabilities.pushNotifications:
            return self._handle_push_notification_agent(
                dm_context=dm_context, rpc_request=rpc_request
            )
        elif agent.capabilities.streaming:
            return self._handle_streaming_agent(
                dm_context=dm_context, rpc_request=rpc_request
            )

    def _handle_streaming_agent(
        self, dm_context: DMContext, rpc_request: a2a.SendMessageRequest
    ) -> str:
        LoggingManager.agent_log_entry(
            dm_context.channel_id, "REQUEST", rpc_request.model_dump()
        )

        with self.http_client.post(
            dm_context.agent.base_url, json=rpc_request.model_dump(), stream=True
        ) as res:
            content_type = res.headers.get("Content-Type", "")
            if "text/event-stream" not in content_type:
                raise ValueError("Expected text/event-stream response")

            standard_msg.message = ""

            for line in res.iter_lines(decode_unicode=True):
                if line and line.strip() == "data: [DONE]":
                    break
                if line and line.startswith("data:"):
                    json_data = line[len("data: ") :]
                    a2a_response = a2a.SendMessageResponse.model_validate_json(
                        json_data
                    )

                    if a2a_response.result.kind == "message":
                        standard_msg = (
                            self.response_manager.extract_media_and_text_parts(
                                message_parts=a2a_response.result.parts,
                                standard_msg=standard_msg,
                            )
                        )

            self.message_sender.send_to_dm_channel(standard_msg)
        logger.error("No valid data received from stream")

    def _handle_push_notification_agent(
        self, dm_context: DMContext, rpc_request: a2a.SendMessageRequest
    ) -> str:
        """Handle agent with push notification support"""
        # Configure push notifications
        push_notification_url = URLManager.get_webhook_url(
            self.config.app_env, dm_context.channel_id
        )

        # Get API key
        api_key_obj = self.db_service.fetch_single_row(
            query=queries.fetch_api_key,
            model_class=None,
            params=(dm_context.channel_id,),
        )
        api_key = api_key_obj.get("agent_api_key") if api_key_obj else None

        # Configure push notification
        configuration = a2a.MessageSendConfiguration(
            acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
            historyLength=1,
            pushNotificationConfig=a2a.PushNotificationConfig(
                url=push_notification_url,
                authentication=a2a.PushNotificationAuthenticationInfo(
                    credentials=api_key, schemes=["TelexApiKey"]
                ),
            ),
            blocking=False,
        )
        rpc_request.params.configuration = configuration

        LoggingManager.agent_log_entry(
            dm_context.channel_id, "REQUEST", rpc_request.model_dump(), dm_context.agent
        )

        # Send request
        res = self.http_client.post(
            dm_context.agent.base_url, json=rpc_request.model_dump()
        )
        a2a_response = a2a.SendMessageResponse.model_validate_json(res.text)

        LoggingManager.agent_log_entry(
            dm_context.channel_id,
            "IMMEDIATE RESPONSE",
            a2a_response.model_dump(),
            dm_context.agent,
        )

        if hasattr(a2a_response, "result") and a2a_response.result:
            self.response_manager.handle_send_message_success_response(dm_context)

        if hasattr(a2a_response, "error") and a2a_response.error:
            self.response_manager.handle_send_message_error_response(
                dm_context, a2a_response
            )

        return "Finished sending message, expecting push notification response"

    def _handle_blocking_agent(
        self, dm_context: DMContext, rpc_request: a2a.SendMessageRequest
    ) -> str:
        """Handle agent without push notification support (blocking)"""
        # Send request
        LoggingManager.agent_log_entry(
            dm_context.channel_id, "REQUEST", rpc_request.model_dump()
        )
        res = self.http_client.post(
            dm_context.agent.base_url, json=rpc_request.model_dump()
        )

        # Log response
        try:
            response_data = res.json()
        except ValueError:
            response_data = res.text
        LoggingManager.agent_log_entry(
            dm_context.channel_id, "IMMEDIATE RESPONSE", response_data
        )

        # Parse response
        a2a_response = a2a.SendMessageResponse.model_validate_json(res.text)

        if hasattr(a2a_response, "result") and a2a_response.result:
            self.response_manager.handle_send_message_success_response(
                dm_context,
                a2a_response,
            )

        if hasattr(a2a_response, "error") and a2a_response.error:
            self.response_manager.handle_send_message_error_response(
                dm_context, a2a_response
            )

        # Send response
        # self.message_sender.send_to_dm_channel(standard_msg)

        return "Finished direct message processing"


if __name__ == "__main__":
    from telex_queue_processor.config.container import ServiceContainer
    from telex_queue_processor.config.app_config import config

    container = ServiceContainer(config)
    msg_service = container.get_message_service()
    dm_processor = msg_service.dm_processor

    raw_data = {
        "agent_id": "0198af1d-e702-797f-a8b9-6985c4263625",
        "channel_id": "01990b4b-e999-73f9-80c8-ecde1e7a5b0a",
        "message_content": {
            "channel_id": "01990b4b-e999-73f9-80c8-ecde1e7a5b0a",
            "is_channel_conversation": False,
            "media": [],
            "mentions": [],
            "message": "Yo fool",
            "org_id": "0192143b-1ab8-7a42-85eb-82b2dd86f08e",
            "thread_id": "0198a3f3-500a-7d13-b6ef-a3a140150eb8",
            "type": "message/thread",
            "user_id": "0192142c-02cc-7a41-b8bf-d0b7dc73d91b",
        },
        "org_id": "0192143b-1ab8-7a42-85eb-82b2dd86f08e",
        "return_url": "https://api.staging.telex.im/api/v1/dms/bot-dm-response",
    }

    dm_context = dm_processor._create_dm_context(raw_data)
    dm_processor._attach_agent_to_context(dm_context)

    print(dm_context.agent)
