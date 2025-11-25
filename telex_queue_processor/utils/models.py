from pydantic import BaseModel
from typing import Type, TypeVar

T = TypeVar('T', bound=BaseModel)

def parse_model(data: dict, model_class: Type[T]) -> T:
    return model_class.model_validate(data)