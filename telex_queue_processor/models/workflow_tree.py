from typing import Optional
from telex_queue_processor.models.orchestrator import (
    Workflow,
    Agent,
    WorkflowNode,
    Connection,
)
from telex_queue_processor.config.structlogging import log

class AgentNode:
    def __init__(self, agent: Agent):
        self.agent = agent
        self.children: list["AgentNode"] = []

    @property
    def id(self) -> str:
        return self.agent.id

    def add_child(self, child: "AgentNode"):
        self.children.append(child)


class WorkflowTree:
    def __init__(self, workflow: Workflow, current_node_name: Optional[str] = None):
        self.current_node_name = current_node_name
        self.workflow = Workflow.model_validate(workflow)
        self.roots: list[WorkflowNode] = []
        self._build_tree()

    def _build_tree(self):
        # Case 1: There are defined connections → use normal connection-based tree building
        if self.workflow.connections:
            for node in self.workflow.nodes:
                if node and node.is_trigger_node:
                    tree = self._walk_tree(node)
                    self.roots.append(tree)
        else:
            # Case 2: No connections → assume sequential linking
            self._build_sequential_tree()

    def _build_sequential_tree(self):
        """Handles case when there are no explicit connections.
        Nodes are assumed to follow each other in sequence.
        """
        if not self.workflow.nodes:
            return

        # Link nodes sequentially
        for i, node in enumerate(self.workflow.nodes):
            if i + 1 < len(self.workflow.nodes):
                node.children = [self.workflow.nodes[i + 1]]
            else:
                node.children = []

        # Assume the first node is the root
        self.roots = [self.workflow.nodes[0]]

    def _walk_tree(self, root_node: WorkflowNode):
        name = root_node.name
        connection: Connection = self.workflow.connections.get(name)

        if connection:
            try:
                main_1st_elem = connection.main[0][0]
                next_node_name = main_1st_elem.node

                root_node.children = [
                    node for node in self.workflow.nodes if node.name == next_node_name
                ]

                for node in root_node.children:
                    self._walk_tree(node)

                return root_node

            except IndexError:
                print("Cannot go further in iteration.")
        else:
            # Fallback: no connection for this node, mark as leaf
            root_node.children = []
            return root_node

    async def get_settings():
        return {
            "api_key": {
                "value": "",
                "value_type": "string",
                "example_value": "",
                "description": "The API key for the downstream weather api",
                "from_conversation": False,
            },
            "timezone": {
                "value": [],
                "value_type": "list",
                "value_options": ["GMT", "GMT+1"],
                "example_value": "GMT+1",
                "description": "The timezone for the downstream weather API",
                "from_conversation": True,
            },
            "location": {
                "value": "",
                "value_type": "string",
                "description": "The location which the weather API would like to get weather for",
                "example_value": "Rio de Jeneiro",
                "from_conversation": True,
            },
        }

    @property
    def current_node(self) -> Optional[WorkflowNode]:
        if not self.current_node_name:
            return self.root_node

        for node in self.workflow.nodes:
            if node.name == self.current_node_name:
                return node

        return None

    def move_to_next_node(self) -> Optional["WorkflowNode"]:
        """Advance to the next node (first child of current node)."""
        if not self.current_node:
            raise ValueError("Current node is not set.")

        if not self.current_node.children:
            # no children → end of path
            return None

        # pick the first child (can extend with branching logic later)
        next_node = self.current_node.children[0]
        self.current_node_name = next_node.name
        return next_node

    @property
    def root_node(self) -> WorkflowNode:
        """Returns the single root agent."""
        return self.roots[0]

    def _recursive_print(self, node: WorkflowNode, level=0) -> list[str]:
        padding = "" if level == 0 else "\n" + " " * level
        lines = [padding, node.name]
        for child_node in node.children:
            lines.extend(self._recursive_print(child_node, level + 1))
        return lines

    @property
    def tree_represetation(self):
        repr = []
        for root in self.roots:
            repr.extend(self._recursive_print(root))
        return "".join(repr)

    def __str__(self):
        return self.tree_represetation


if __name__ == "__main__":
    from telex_queue_processor.features.agent_communication.misc import (
        n8n_native_format,
    )
    from telex_queue_processor.models.orchestrator import Workflow

    workflow = Workflow(**n8n_native_format)
    workflow_tree = WorkflowTree(workflow)
