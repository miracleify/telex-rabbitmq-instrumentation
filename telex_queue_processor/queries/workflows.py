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
get_skill_config = """
   SELECT config FROM agent_skills where skill_id=%s; 
"""

get_workflow_node_outputs = """
    SELECT context FROM workflow_executions where id=%s;
"""