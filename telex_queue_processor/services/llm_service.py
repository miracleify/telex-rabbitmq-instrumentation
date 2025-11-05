from typing import Any, Union
from pydantic_ai import Agent as PydanticAgent
from pydantic_ai.models.google import GoogleModel
from pydantic_ai.providers.google import GoogleProvider
from pydantic_ai.models.openai import OpenAIModel
from pydantic_ai.providers.openai import OpenAIProvider

from pydantic_ai.messages import (
    ModelRequest,
    ModelResponse,
    TextPart,
    UserPromptPart,
    SystemPromptPart,
)

from telex_queue_processor.core.types.llm_types import HistoryList, OpenAIConversationStructure
from telex_queue_processor.models.orchestrator import LangchainOpenAIMessage
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.config.structlogging import log
from openai import OpenAI

class LLMService:
    def __init__(self, *, config: AppConfig):
        self.config = config
        if self.config.use_openrouter:
            self.openai_client = OpenAI(api_key=config.openrouter_api_key, base_url=self.config.openrouter_base_url)
        else:
            self.openai_client = OpenAI(api_key=config.openai_api_key)

        self.openrouter_client = OpenAI(api_key=config.openrouter_api_key, base_url=self.config.openrouter_base_url)

    @property
    def general_model(self) -> GoogleModel:
        return GoogleModel(
            self.config.gemini_model,
            provider=GoogleProvider(api_key=self.config.gemini_api_key),
        )
    
    @property
    def pydantic_openai_model(self) -> OpenAIModel:
        return OpenAIModel(
            self.config.openai_model,
            provider=OpenAIProvider(api_key=self.config.openai_api_key),
        )
    
    def get_content(self, source: dict):
        try:
            msg = source.get("message")
            media_list = source.get("media")
            media_files = []

            if media_list:
                for file in media_list:
                    if file:
                        file_type = file.get("file_type", "")
                        mime_type = file.get("mime_type", "")
                        file_link = file.get("file_link", "")
                        file_name = file.get("file_name", "")

                        media_files.append(f"""
                        file name: {file_name}
                        file_type: {file_type}
                        mime_type: {mime_type}
                        file_link: {file_link}           
                        """)

            media = "\n".join(media_files)

            return msg + media
        except Exception as e:
            log.error("an exception occured while trying to get content from elasticsearch")



    def elastic_output_to_openai_format(self, elastic_output: dict[str, Any]) -> list[OpenAIConversationStructure]:
        final = []

        for out in elastic_output:
            source = out.get("_source")

            content = self.get_content(source)
            if source.get("user_type") == "bot":
                final.append({"role": "assistant", "content": content})
            elif source.get("user_type") == "user":

                final.append({"role": "user", "content": content})

        return final

    def elastic_output_to_pydantic_format(self, elastic_output: dict[str, Any]):
        final = []

        for out in elastic_output:
            source = out.get("_source")

            content = source.get("message")
            if source.get("user_type") == "bot":
                final.append({"content": content, "part_kind": "text"})
            elif source.get("user_type") == "user":
                final.append({"content": content, "part_kind": "user-prompt"})

        return final

    def create_message_history(self, json_history) -> HistoryList:
        message_history = []

        for part in json_history:
            part_kind = part.get("part_kind")
            content = part.get("content")

            if part_kind == "system-prompt":
                message_history.append(
                    ModelRequest(parts=[SystemPromptPart(content=content)])
                )
            elif part_kind == "user-prompt":
                message_history.append(
                    ModelRequest(parts=[UserPromptPart(content=content)])
                )
            elif part_kind == "text":
                message_history.append(
                    ModelResponse(parts=[TextPart(content=content)])
                )

        return message_history

    def attach_system_prompt(self, conversation_history: HistoryList, system_prompt: str) -> HistoryList:
        conversation_history.insert(0, ModelRequest(parts=[SystemPromptPart(content=system_prompt)]))

        return conversation_history
    
    def attach_latest_response(self, message_history: HistoryList, latest_response: str) -> HistoryList:
        message_history.append(ModelResponse(parts=[TextPart(content=latest_response)]))
        return message_history
    
    def remove_system_prompt(self, message_history: HistoryList):
        system_prompt = message_history[0]
        message_history.remove(system_prompt)
        return message_history
    
    def message_model(self, *, model: str, existing_messages: list[LangchainOpenAIMessage], message: str):

        system_prompt = ""

        first_existing_msg = LangchainOpenAIMessage(role="system", content="You are a helpful assistant")

        try:
            first_existing_msg = existing_messages[0]
        except IndexError:
            pass

        if first_existing_msg.role == "system":
            system_prompt = first_existing_msg.content

        agent = PydanticAgent(self.general_model, system_prompt=system_prompt)

        result = agent.run_sync(message)

        return result.output
