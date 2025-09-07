import re

def strip_markdown_fences(s: str) -> str:
    """
    Extract JSON content between triple backtick fences.
    Supports optional 'json' after the opening backticks.
    Returns the inner JSON or the original string if no match.
    """
    match = re.search(r"```(?:json)?\s*([\s\S]*?)\s*```", s)
    return match.group(1).strip() if match else s.strip()