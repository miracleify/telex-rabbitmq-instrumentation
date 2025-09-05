import re

def strip_markdown_fences(s: str) -> str:
    # Remove triple backticks and optional "json" language tag
    return re.sub(r"^```(?:json)?\s*|\s*```$", "", s.strip(), flags=re.MULTILINE)