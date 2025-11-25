from typing import Any, Optional
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.models.orchestrator import Workflow, Agent, Connection, WorkflowSettings
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.config.structlogging import log
import telex_queue_processor.queries.integrations as queries
from psycopg2.extras import RealDictCursor

class WorkflowHelper:
    def __init__(self, db_service: DatabaseService):
        self.db_service = db_service

    def get_workflow_by_channel_id(self, channel_id: str) -> Optional[Workflow]:
        base_workflow = self.db_service.fetch_single_row(
            queries.fetch_workflow_by_channel_id, params=(channel_id,)
        )

        if not base_workflow: return None

        return self._get_complete_workflow(base_workflow)

    def get_workflow_by_id(self, workflow_id: str) -> Optional[Workflow]:
        base_workflow = self.db_service.fetch_single_row(
            queries.fetch_workflow_by_id, params=(workflow_id,)
        )

        if not base_workflow: return None

        return self._get_complete_workflow(base_workflow)

    def _get_complete_workflow(self, base_workflow: RealDictCursor) -> Workflow:
        log.info("Base workflow", base_workflow=base_workflow)
        if not base_workflow:
            raise ValueError("Base workflow not found")

        
        agents = base_workflow.get("agents")

        if len(agents) < 1:
            raise RuntimeError(
                "There should be one or more agents in the workflow")

        agent_details = self.db_service.fetch_rows_for_multiple_ids(
            base_query=queries.fetch_agent_details_by_ids, ids=agents
        )

        def convert_to_agent_format(agent_detail: dict[str, Any]):
            if not agent_detail:
                return {}

            def response_mode(capabilities: dict[str, Any]):
                if not capabilities:
                    return "webhook"
                
                capabilities = a2a.AgentCapabilities.model_validate(
                    capabilities
                )

                if capabilities.pushNotifications:
                    return "webhook"
                elif capabilities.streaming:
                    return "streaming"

                return "webhook"

            return Agent(
                id=agent_detail.get("id"),
                name=agent_detail.get("name"),
                type="agent",
                url=agent_detail.get("url"),
                responseMode=response_mode(agent_detail.get("capabilities")),
                settings={},
            )

        base_workflow["agents"] = [
            convert_to_agent_format(agent_detail)
            for agent_detail in agent_details
        ]

        def get_connections(agents: list[Agent]):
            connections = []
            if not agents: return connections

            for i in range(1, len(agents)):
                prev_agent = agents[i - 1]
                current_agent = agents[i]

                connections.append(
                    Connection(
                        from_=prev_agent.id,
                        to=current_agent.id,
                        condition="success",
                    )
                )

            return connections

        base_workflow["connections"] = get_connections(base_workflow.get("agents"))
        base_workflow["settings"] = WorkflowSettings()

        return Workflow(**base_workflow)
