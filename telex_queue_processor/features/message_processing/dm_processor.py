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

from pydantic import BaseModel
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
    LoggingManager,
    URLManager,
)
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
            self._set_as_dm_channel(dm_context)

            existing_tasks_result = self.task_manager.process_existing_tasks(dm_context)

            if existing_tasks_result.should_return_early:
                return existing_tasks_result.early_return_message

            self._attach_agent_to_context(dm_context)

            # debug_return = self.debug_manager.handle_debug_mode(dm_context)
            # if debug_return.should_return_early:
            #     return debug_return.early_return_message

            await self._handle_chat_completion(dm_context)

        except Exception as e:
            self.logger.error(f"Error processing direct message: {e}")
            raise MessageProcessingError(f"Failed to process direct message: {str(e)}")

    async def _stream_agent_response(
        self,
        *,
        agent: PydanticAgent,
        dm_context: DMContext,
        message_history: HistoryList,
        raw_conversation: Optional[dict[str, Any]],
    ):
        final_text = ""
        thread_id = str(uuid4())

        log.info("Original thread id", t=dm_context.standard_msg.thread_id)

        has_workflow = dm_context.agent.workflow

        if has_workflow:
            workflow_name = dm_context.agent.workflow.name or ""
            workflow_description = dm_context.agent.workflow.description or ""

            workflow_check_agent = PydanticAgent(
                self.llm_service.pydantic_openai_model,
                system_prompt=f"""
                Based on the conversation so far, should we run a workflow?
                
                ----------------------------------------------------------
                A workflow is a combination of several skills that an Agent can do. 
                An example is a Gmail skill. 
                The Gmail skill allows an agent to send emails.
                A skill has settings that exist within the database of Telex. You do not have to worry about this tho.
                ----------------------------------------------------------

                Here's the workflow name and description that is attached to you:

                name: {workflow_name}
                description: {workflow_description}
                """,
                output_type=ShouldRunWorkflow,
            )

            workflow_check = await workflow_check_agent.run(
                dm_context.message_text, message_history=message_history
            )

            log.info("Should run workflow", run=workflow_check.output.should_run)

            history_list = self.llm_service.elastic_output_to_openai_format(
                raw_conversation
            )

            workflow_is_running = workflow_check.output.should_run

            if workflow_is_running:
                await self.orchestrator_service.register_workflow(
                    validated_workflow=dm_context.agent.workflow,
                    standard_msg=dm_context.standard_msg,
                    message_history=history_list,
                )

            
            if workflow_is_running:
                system_message = f"The {dm_context.agent.workflow.name} workflow is already running. Please compose a useful message to inform the user of this."
                async with agent.run_stream(
                    system_message, message_history=message_history
                ) as response:
                    try:
                        
                        is_connected = await self.centrifuge_service.connect(
                            dm_context.channel_id
                        )

                        if not (is_connected):
                            log.error("Could not connect to Centrifugo")
                            return

                        log.info("now streaming from agent")
                        async for stream_response in response.stream_text(
                            delta=True, debounce_by=None
                        ):
                            dm_context.set_message(stream_response)
                            final_text += stream_response
                            await self.centrifuge_service.send_dm_message(
                                dm_context.standard_msg, thread_id=thread_id
                            )
                    finally:
                        await self.centrifuge_service.disconnect()
        
        else:
            async with agent.run_stream(
                dm_context.message_text, message_history=message_history
            ) as response:
                try:
                    
                    is_connected = await self.centrifuge_service.connect(
                        dm_context.channel_id
                    )

                    if not (is_connected):
                        log.error("Could not connect to Centrifugo")
                        return

                    log.info("now streaming from agent")
                    async for stream_response in response.stream_text(
                        delta=True, debounce_by=None
                    ):
                        dm_context.set_message(stream_response)
                        final_text += stream_response
                        await self.centrifuge_service.send_dm_message(
                            dm_context.standard_msg, thread_id=thread_id
                        )
                finally:
                    await self.centrifuge_service.disconnect()


        # log.info("Final Avatar url", url=dm_context.standard_msg.avatar_url)

        dm_context.set_message(final_text)
        dm_context.set_thread_id(thread_id)
        log.info("Final thread id", t=dm_context.standard_msg.thread_id)
        self.message_sender.send_to_dm_channel(dm_context.standard_msg)


        if not dm_context.agent.workflow:
            return
        
        new_message_history = self.llm_service.attach_latest_response(
            message_history=message_history, latest_response=final_text
        )

        # workflow_check_agent = PydanticAgent(
        #     self.llm_service.pydantic_openai_model,
        #     system_prompt=f"""
        #     Based on the conversation so far, should we run a workflow?
             
        #     ----------------------------------------------------------
        #     A workflow is a combination of several skills that an Agent can do. 
        #     An example is a Gmail skill. 
        #     The Gmail skill allows an agent to send emails.
        #     A skill has settings that exist within the database of Telex. You do not have to worry about this tho.
        #     ----------------------------------------------------------

        #     Here's the workflow name and description that is attached to you:

        #     name: {dm_context.agent.workflow.name}
        #     description: {dm_context.agent.workflow.description}
        #     """,
        #     output_type=ShouldRunWorkflow,
        # )

        # workflow_check = await workflow_check_agent.run(
        #     final_text, message_history=new_message_history
        # )

        # log.info("Should run workflow", run=workflow_check.output.should_run)
        # history_list = self.llm_service.elastic_output_to_openai_format(
        #     raw_conversation
        # )
        # if workflow_check.output.should_run:
        #     await self.orchestrator_service.register_workflow(
        #         validated_workflow=dm_context.agent.workflow,
        #         standard_msg=dm_context.standard_msg,
        #         message_history=history_list,
        #     )

    def get_tool_input_function_style(self, input_list: dict[str, Any]):
        tools = [
            {
                "type": "function",
                "name": "get_weather",
                "description": "Fetch current weather for a city using Open-Meteo.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "text": {
                            "type": "string",
                            "description": "City name (e.g., Lagos, London, Tokyo).",
                        }
                    },
                    "required": ["text"],
                },
            }
        ]

        response = self.llm_service.openai_client.responses.create(
            model=self.config.openai_function_calls_model,
            tools=tools,
            input=input_list,
        )

        if response.output:
            args = json.loads(response.output[0].arguments)
            args_dict = json.loads(args)
            return args_dict.get("text")

        return None

    def make_input_extractor_agent(self, subskill_schema: dict):
        """
        Dynamically creates an extractor agent based on the A2A subskill schema.
        """
        schema_name = subskill_schema.get("name", "Unknown Skill")
        schema_desc = subskill_schema.get("description", "")
        schema_examples = subskill_schema.get("examples", [])

        system_prompt = f"""
        You are an extractor agent.

        The skill is: {schema_name}
        Description: {schema_desc}

        The skill expects plain text input similar to these examples:
        {schema_examples}

        Given the conversation history, extract the most appropriate input
        that matches these examples and return it as text.
        """

        agent = PydanticAgent(
            self.llm_service.pydantic_openai_model,
            system_prompt=system_prompt,
        )

        @agent.tool
        async def extract_text(ctx: RunContext[None]) -> str:
            """
            Extract the input string for the skill, based on the conversation.
            """
            return "Abuja"
            # conversation_text = " ".join(
            #     getattr(m, "content", "") for m in ctx.messages
            # )
            # # Minimal default fallback: just return last user message
            # return conversation_text.strip().splitlines()[-1]

        return agent

    async def _handle_chat_completion(self, dm_context: DMContext):
        last_n_msgs = self.db_service.get_last_n_messages(
            channel_id=dm_context.channel_id, source_type="threads", limit=20
        )

        conversation = self.llm_service.elastic_output_to_pydantic_format(last_n_msgs)
        message_history = self.llm_service.create_message_history(conversation)
        history_with_system_prompt = self.llm_service.attach_system_prompt(
            message_history, dm_context.agent.system_prompt
        )

        agent = PydanticAgent(
            self.llm_service.pydantic_openai_model,
            system_prompt=dm_context.agent.system_prompt,
        )

        await self._stream_agent_response(
            agent=agent,
            dm_context=dm_context,
            message_history=history_with_system_prompt,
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

        fetched_agent =  self.db_service.fetch_single_row(
            query=query,
            model_class=TelexAgent,
            params=params,
        )

        if not fetched_agent:
            raise AgentNotFoundError(f"No agent found for agent_id: {context.agent_id} and org_id: {context.org_id}")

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
