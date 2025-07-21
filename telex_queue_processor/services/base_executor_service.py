# telex_queue_processor/services/base_executor_service.py

from datetime import datetime, timezone
from telex_queue_processor.models.orchestrator import StepExecution, StepExecutionStatus, Workflow
from telex_queue_processor.celery_tasks.step_level_tasks import run_agent_step


class BaseExecutorService:
    def _create_step_execution(self, session, workflow_execution_id: str, agent_id: str) -> StepExecution:
        step = StepExecution(
            workflow_execution_id=workflow_execution_id,
            agent_id=agent_id,
            status=StepExecutionStatus.pending,
            created_at=datetime.now(timezone.utc),
        )
        session.add(step)
        session.commit()
        session.refresh(step)
        return step

    def _enqueue_agent(self, step_id: str, agent_config: dict, input_data: dict, workflow: Workflow):
        input_data["_workflow"] = workflow.model_dump()
        run_agent_step.delay(
            step_execution_id=step_id,
            agent_config=agent_config,
            input_data=input_data,
        )

    def _get_entry_agents(self, workflow: Workflow) -> list[dict]:
        incoming_targets = {conn.to for conn in workflow.connections}
        return [
            agent.model_dump()
            for agent in workflow.agents
            if agent.id not in incoming_targets
        ]

    def _get_next_agents(self, current_agent_id: str, workflow: Workflow) -> list[dict]:
        downstream_ids = [
            conn.to
            for conn in workflow.connections
            if conn.from_ == current_agent_id and conn.condition == "success"
        ]
        return [
            agent.model_dump()
            for agent in workflow.agents
            if agent.id in downstream_ids
        ]
