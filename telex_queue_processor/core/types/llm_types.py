from typing import Optional, Union
from pydantic import BaseModel
from pydantic import Field
from pydantic_ai.messages import (
    ModelRequest,
    ModelResponse
)

class DMChatOutputType(BaseModel):
    chat_response: str
    should_run_workflow: bool
    workflow_input: Optional[str] = Field(default=None, description="The full, complete input that downstream llms or services will need to work on. So assuming the initial input required you to generate text, you will put it in here.") # in the future, this will be tool call so that the agent can simply pass all given input to the workflow runner

class ShouldRunWorkflow(BaseModel):
    should_run_workflow: bool
    workflow_input_text: Optional[str] = Field(default=None, description="The input text that should be passed to the workflow runner. only present when a workflow should be run") 

HistoryList = list[Union[ModelRequest, ModelResponse]]