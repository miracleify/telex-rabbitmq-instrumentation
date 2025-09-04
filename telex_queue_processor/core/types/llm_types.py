from typing import Optional, Union
from pydantic import BaseModel
from pydantic import Field
from pydantic_ai.messages import (
    ModelRequest,
    ModelResponse
)
from telex_queue_processor.models.a2a import Part
from pydantic import ConfigDict

class DMChatOutputType(BaseModel):
    chat_response: str
    should_run_workflow: bool
    workflow_input: Optional[str] = Field(default=None, description="The full, complete input that downstream llms or services will need to work on. So assuming the initial input required you to generate text, you will put it in here.") # in the future, this will be tool call so that the agent can simply pass all given input to the workflow runner

class ShouldRunWorkflow(BaseModel):
    should_run: bool

class InputStructure(BaseModel):
    # model_config = ConfigDict(extra="allow")

    text: str = Field(description="The single chess notation move required for the next move")

HistoryList = list[Union[ModelRequest, ModelResponse]]