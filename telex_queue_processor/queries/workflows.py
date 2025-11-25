fetch_pending_scheduled_tasks = """
    SELECT id FROM channel_workflow_schedules 
    WHERE status = 'pending' 
        AND scheduled_time <= NOW() + INTERVAL '1 minute'
        AND scheduled_time > NOW()
    ORDER BY scheduled_time ASC 
    FOR UPDATE SKIP LOCKED 
    LIMIT 1000
"""

queue_pending_scheduled_tasks = """
    WITH selected_tasks AS (
    SELECT id FROM channel_workflow_schedules 
    WHERE status = 'pending' 
        AND scheduled_time <= NOW() + INTERVAL '1 minute'
        AND scheduled_time > NOW()
    ORDER BY scheduled_time ASC 
    FOR UPDATE SKIP LOCKED 
    LIMIT 1000
    )
    UPDATE channel_workflow_schedules 
    SET status = 'queued', queued_at = NOW()
    FROM selected_tasks 
    WHERE channel_workflow_schedules.id = selected_tasks.id
    RETURNING *;
"""


get_flaky_skill_config = """
   SELECT config FROM agent_skills where agent_id=%s; 
"""

# using node id here
# Node id isn't unique on the table
# adding agent id so it fetches the exact copy of the skill attached to the current agent
get_skill_config = """
   SELECT config FROM agent_skills where skill_id=%s and agent_id=%s; 
"""

get_skill_properties_and_parameters = """
   SELECT config, parameters FROM agent_skills where skill_id=%s and agent_id=%s; 
"""

get_workflow_node_outputs = """
    SELECT context FROM workflow_executions where id=%s;
"""

get_default_skill_parameters = """
   SELECT parameters FROM agent_skills where node_type=%s and agent_id=%s; 
"""

get_node_credentials = """
    SELECT credentials FROM credentials where id=%s; 
"""