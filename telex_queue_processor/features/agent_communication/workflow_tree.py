from typing import Optional
from collections import defaultdict
from telex_queue_processor.models.orchestrator import Workflow, Agent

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
    def __init__(self, workflow: Workflow, current_agent_id: Optional[str] = None):
        self.workflow = Workflow.model_validate(workflow)
        self.current_agent_id = current_agent_id
        self.agent_map: dict[str, AgentNode] = {
            agent.id: AgentNode(agent) for agent in workflow.agents
        }
        self.roots: list[AgentNode] = []
        self._build_tree()

    def _build_tree(self):
        children_map = defaultdict(list)
        all_agent_ids = {agent.id for agent in self.workflow.agents}
        to_ids = set()

        for conn in self.workflow.connections:
            children_map[conn.from_].append(conn.to)
            to_ids.add(conn.to)

        # Set children
        for from_id, to_list in children_map.items():
            parent = self.agent_map[from_id]
            for to_id in to_list:
                child = self.agent_map[to_id]
                parent.add_child(child)

        root_ids = all_agent_ids - to_ids

        if len(root_ids) != 1:
            raise ValueError(f"Workflow must have exactly one root agent, found: {len(root_ids)}")

        self.roots = [self.agent_map[rid] for rid in root_ids]

    @property
    def current_agent(self) -> Agent:
        """Returns a single current agent"""
        if not self.current_agent_id:
            raise ValueError("No current_agent_id provided in the workflow tree.")

        if self.current_agent_id not in self.agent_map:
            raise ValueError(f"Agent with id '{self.current_agent_id}' not found in workflow.")

        return self.agent_map[self.current_agent_id].agent
    
    @property
    def root_agent(self) -> Agent:
        """Returns the single root agent."""
        return self.roots[0].agent

    def get_next_agents(self, agent_id: Optional[str] = None) -> list[Agent]:
        lookup_id = agent_id or self.current_agent_id
        if lookup_id and lookup_id in self.agent_map and node.children:
            node = self.agent_map[lookup_id]
            return [child.agent for child in node.children]
        else:
            # If no ID or invalid ID, return root agent(s)
            return [root.agent for root in self.roots]


if __name__ == "__main__":
    from telex_queue_processor.features.agent_communication.misc import dummy_workflow
    from telex_queue_processor.models.orchestrator import Workflow
    import pprint

    # 1. ✅ Valid workflow
    print("---- Valid workflow ----")
    parsed_workflow = Workflow(**dummy_workflow)
    graph = WorkflowTree(workflow=parsed_workflow)
    pprint.pprint([a.id for a in graph.get_next_agents("pdf-to-markdown")])

    # 2. ❌ Missing workflow (None)
    try:
        print("\n---- Missing workflow (None) ----")
        graph = WorkflowTree(workflow=None)  # type: ignore
    except Exception as e:
        print("Caught error:", e)

    # 3. ❌ Malformed workflow: multiple roots
    try:
        print("\n---- Malformed workflow: multiple roots ----")
        malformed = dummy_workflow.copy()
        malformed["connections"] = []  # No connections → all agents are roots
        malformed_workflow = Workflow(**malformed)
        graph = WorkflowTree(workflow=malformed_workflow)
    except Exception as e:
        print("Caught error:", e)

    # 4. ❌ Malformed workflow: no root
    try:
        print("\n---- Malformed workflow: no root ----")
        malformed = dummy_workflow.copy()
        malformed["connections"].append({
            "from": "mailer",
            "to": "pdf-to-markdown",
            "condition": "success"
        })  # Now all nodes have a parent
        malformed_workflow = Workflow(**malformed)
        graph = WorkflowTree(workflow=malformed_workflow)
    except Exception as e:
        print("Caught error:", e)
