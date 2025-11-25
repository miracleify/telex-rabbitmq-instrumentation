from ..helper_classes.orchestrator_executor_helpers import WorkflowExecutionContext
from mcp.types import Tool, CallToolResult, TextContent
from telex_queue_processor.utils.string_utils import strip_markdown_fences
from telex_queue_processor.config.structlogging import log
import json, re
from pprint import pprint

class MCPNodeExecutor:
    """Handles execution of MCP nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    async def execute(self) -> str:
        """Execute MCP node and return output"""
        params = {}

        if self.context.previous_node:
            print("USING NODE OUTPUTS")
            params = self.populate_tool_with_previous_input(tool_args=self.context.current_node.parameters.tool_params)
        else:
            #Get parameter input from message history
            print("using history")
            params = self.extract_tool_input_from_conversation(parameters=self.context.current_node.parameters)
            params = params.get("tool_params", {}) 


        result = await self.context.mcp_client.call_tool(
            server_url=self.context.current_node.parameters.server_url,
            tool_name=self.context.current_node.parameters.tool_name,
            tool_args=params if params is not {} else self.context.current_node.parameters.tool_params,
        )

        # SAVE THE RAW NODE OUTPUT TO THE CONTEXT
        self.context.node_outputs[self.context.current_node.name] = result.model_dump()

        text_output = await self.context.mcp_client.tool_output_to_text(result)

        self.context.standard_msg.message = text_output

        return text_output
    

    def populate_tool_with_previous_input(self, tool_args: dict) -> dict:
        """Prepare node input from node parameters, properties and conversation history and workflow context"""

        params = {}

        placeholders = self.find_placeholders_in_node(tool_args)

        if placeholders:
            print(f"  Found placeholders: {placeholders}")
        else:
            log.info("No placeholders found.")

        # Get the previous node’s output (if any)
        previous_node = self.context.previous_node
        previous_output = self.context.node_outputs.get(previous_node.name) if previous_node else None
        print("PREVIOUS NODE OUTPUTS")
        pprint(previous_output)

        # Resolve expressions inside parameters
        params = self.resolve_expressions(tool_args, previous_output, None)

        print(f"Resolved parameters:")
        pprint(params)

        return params
    

    def extract_tool_input_from_conversation(self, parameters: dict) -> dict:
        """Populate mcp tool parameters with input from conversation history or context"""

        system_prompt = f"""
            You are an mcp tool parameter populator. Given a parameter schema object, fill in values that can be derived from the conversation history.

            ## PARAMETER SCHEMA
            {parameters}

            ## CONVERSATION HISTORY
            {self.context.history_list}

            ## INSTRUCTIONS

            ### 1. PARAMETER ANALYSIS
            - Examine each field in the schema, including nested objects and arrays
            - Identify which parameters can be populated from conversation context
            - Handle both simple fields (strings, numbers) and complex nested structures

            ### 2. VALUE DERIVATION RULES
            - **Direct Mapping**: Use explicit values mentioned by the user
            - **Intelligent Conversion**: Convert related information (e.g., city → lat/lng coordinates)
            - **Context Inference**: Derive values from user intent and context
            - **Preserve Structure**: Maintain the exact schema structure and data types

            ### 3. PRIORITY RULES
            - Prioritize the most recent conversation entries
            - More specific/recent information overrides older/general information
            - Handle conflicting requests by prioritizing recency: if the user has made multiple different requests or provided different data inputs throughout the conversation, 
            focus exclusively on their most recent request and ignore any earlier conflicting instructions or data
            - Preserve existing values unless user explicitly requests changes

            ### 4. HANDLING COMPLEX STRUCTURES
            - For nested objects: populate individual fields while preserving structure
            - For arrays: add/modify array items as needed based on user input
            - For conditional fields: only populate if user intent supports that configuration

            ### 5. EXAMPLES OF INTELLIGENT CONVERSION
            - City name → latitude/longitude coordinates
            - Relative time ("tomorrow") → specific timestamps
            - Natural language → appropriate enum values
            - User descriptions → technical parameter names

            ## OUTPUT REQUIREMENTS
            - Return the COMPLETE parameter object with all original structure intact
            - Update only fields that can be derived from conversation
            - Maintain exact data types (strings, numbers, booleans, arrays, objects)
            - Preserve any existing values not mentioned in conversation

            ## RESPONSE FORMAT
            Return only valid JSON with no additional text:
            ```json
            {json.dumps(parameters.model_dump())}
        """

        response = self.context.llm_service.openai_client.responses.create(
            model=self.context.config.openai_model_for_n8n,
            input=self.context.history_list,
            instructions=system_prompt,
        )

        final_text = None
        if response.output and response.output[0].content:
            final_text = response.output[0].content[0].text

        stripped_ai_response = strip_markdown_fences(final_text)
        log.info("raw AI response: ", response=stripped_ai_response)

        try:
            json_form = json.loads(stripped_ai_response)
            log.info("POPULATED node input")
            pprint(json_form)
            return json_form

        except json.JSONDecodeError as e:
            log.info("And the error is: ", err=e)
            pass


    def resolve_expressions(
        self, params, previous_output=None, initial_input=None, path=None
    ):

        PLACEHOLDER_RE = re.compile(r"=?\{\{\s*\$json\.([\w.]+)\s*\}\}")

        def get_nested_value(data, path):
            """
            Navigate nested dict/list using dot notation: 'content.0.text'
            Returns None if path doesn't exist
            """
            if not data:
                return None
                
            parts = path.split('.')
            current = data
            
            for part in parts:
                try:
                    if isinstance(current, dict):
                        current = current.get(part)
                    elif isinstance(current, list):
                        # Convert to int for list index
                        current = current[int(part)]
                    else:
                        return None
                        
                    if current is None:
                        return None
                except (KeyError, IndexError, ValueError, TypeError):
                    return None
                    
            return current
    

        def _resolve(obj):
            if isinstance(obj, dict):
                return {k: _resolve(v) for k, v in obj.items()}
            if isinstance(obj, list):
                return [_resolve(v) for v in obj]
            if isinstance(obj, str):
                # If the whole string is exactly a single placeholder, return the actual value (preserve type)
                m_full = PLACEHOLDER_RE.fullmatch(obj.strip())
                if m_full:
                    key = m_full.group(1)
                    log.info(
                        "PREV OUTPUT AND KEY", previous_output=previous_output, key=key
                    )
                    if previous_output:
                        value = get_nested_value(previous_output, key)
                        if value is not None:
                            return value
                    return obj

                # Otherwise replace any placeholders embedded in this string.
                def repl(match):
                    key = match.group(1)
                    if previous_output:
                        val = get_nested_value(previous_output, key)
                        if val is not None:
                            # If value is complex, insert its JSON text, else insert string form
                            return (
                                json.dumps(val)
                                if isinstance(val, (dict, list))
                                else str(val)
                            )
                    return match.group(0)

                return PLACEHOLDER_RE.sub(repl, obj)

            # non-str scalar (int, float, None, bool): return as-is
            return obj

        return _resolve(params)
    

    def find_placeholders_in_node(self, node):
        """
        Recursively scan a node’s parameters for placeholders like {{ $json.key }}.
        """
        placeholders = []

        def traverse(obj, path=None):
            if path is None:
                path = []

            if isinstance(obj, dict):
                for key, value in obj.items():
                    current_path = path + [key]
                    if isinstance(value, str) and "{{" in value:
                        match = re.search(r"\$json\.(\w+)", value)
                        placeholders.append(
                            {
                                "path": current_path,
                                "expression": value,
                                "field": match.group(1) if match else None,
                            }
                        )
                    elif isinstance(value, (dict, list)):
                        traverse(value, current_path)
            elif isinstance(obj, list):
                for index, item in enumerate(obj):
                    traverse(item, path + [index])

        traverse(node.get("parameters", {}))
        return placeholders