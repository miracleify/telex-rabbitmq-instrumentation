fetch_integration_by_org_and_channel_id = """
    SELECT 
        oi.integration_id AS id, 
        oi.json_url, 
        oci.channel_id, 
        cis.setting_entry
    FROM organisation_integrations AS oi 
    INNER JOIN organisation_channels_integrations AS oci
        ON oi.integration_id = oci.integration_id 
    INNER JOIN custom_integrations_settings AS cis
        ON oi.integration_id = cis.integration_id
    WHERE oi.org_id::text LIKE %s 
        AND oci.channel_id = %s
        AND oi.is_active = TRUE 
        AND oci.is_active = TRUE
        AND oi.json_url IS NOT NULL;
"""

fetch_integrations_by_channel_and_org_id = """
    SELECT 
        oci.integration_id, 
        oci.channel_id,
        oi.*
    FROM 
        organisation_channels_integrations AS oci
    INNER JOIN 
        organisation_integrations AS oi
        ON oi.integration_id = oci.integration_id
    WHERE 
        oci.channel_id=%s
        AND oi.org_id=%s
        AND oci.is_active = TRUE;
"""

fetch_channel_id_by_webhook_slug = """
    SELECT channel_id FROM "webhooks" WHERE webhook_slug = %s LIMIT 1
"""

fetch_interval_integrations = """
    SELECT DISTINCT ON (oci.integration_id, oci.channel_id) 
        cis.setting_entry,
        oci.channel_id,
        oi.json_url
    FROM "organisation_channels_integrations" AS oci
    LEFT JOIN "custom_integrations_settings" AS cis 
        ON cis.integration_id = oci.integration_id
    LEFT JOIN "organisation_integrations" AS oi 
        ON oci.integration_id = oi.integration_id
    INNER JOIN "channels" AS c  -- Ensure the channel exists
        ON oci.channel_id = c.id
    INNER JOIN "organisations" AS o -- Ensure the organisation still exists
        ON oci.org_id = o.id
    WHERE oi.json_url IS NOT NULL
        AND oci.is_active = TRUE
        AND oi.is_active = TRUE
        AND cis.setting_entry::TEXT ILIKE '%%"interval"%%'
    ORDER BY oci.integration_id, oci.channel_id, oci.updated_at DESC
"""

fetch_interval_integrations_with_limit = f"""
    {fetch_interval_integrations} LIMIT %s
"""

fetch_count_of_interval_integrations = f"""
    SELECT COUNT(*) FROM ({fetch_interval_integrations}) AS interval_integrations
"""

# not in use
fetch_count_of_integrations = """
    SELECT COUNT(*) FROM (
        SELECT DISTINCT ON (oci.integration_id, oci.channel_id)
            oci.channel_id,
            cis.setting_entry,
            oi.json_url
        FROM "organisation_channels_integrations" AS oci
        LEFT JOIN "custom_integrations_settings" AS cis
            ON cis.integration_id = oci.integration_id
        LEFT JOIN "organisation_integrations" AS oi
            ON oci.integration_id = oi.integration_id
        WHERE oi.json_url IS NOT NULL
            AND oci.is_active = TRUE
            AND oi.is_active = TRUE
        ORDER BY oci.integration_id, oci.channel_id, oci.updated_at DESC
    ) AS subquery;
"""

fetch_agent_details = """
    SELECT oi.integration_id AS id, json_url, setting_entry 
    FROM "organisation_integrations" AS oi 
    LEFT JOIN "custom_integrations_settings" AS cis 
        ON oi.integration_id=cis.integration_id 
    WHERE oi.is_active=TRUE
    AND oi.integration_id::text LIKE %s;
"""

fetch_agent_details_by_agent_and_org_id = """
    SELECT oi.integration_id AS id, json_url, setting_entry, oi.org_id, oi.app_url as base_url, oi.capabilities 
    FROM "organisation_integrations" AS oi 
    LEFT JOIN "custom_integrations_settings" AS cis 
        ON oi.integration_id=cis.integration_id 
    WHERE oi.is_active=TRUE
    AND oi.integration_id::text LIKE %s
    AND oi.org_id::text LIKE %s;
"""

fetch_telex_agent_by_agent_and_org_id = """
    SELECT 
        oi.integration_id AS id, 
        oi.org_id, 
        oi.app_logo as avatar_url,
        oi.app_name AS name, 
        oi.app_description AS description, 
        oi.system_prompts,
        aw.raw_entry AS workflow
    FROM organisation_integrations AS oi 
    LEFT JOIN agent_workflows AS aw
    ON aw.agent_id = oi.integration_id
    WHERE oi.is_active = TRUE
    AND oi.integration_id = %s
    AND oi.org_id = %s;
"""

fetch_telex_agent_by_dm_channel_id = """
    SELECT 
        oi.integration_id AS id, 
        oi.org_id,
        oi.app_logo as avatar_url,
        oi.app_name AS name, 
        oi.app_description AS description, 
        oi.system_prompts
    FROM organisation_integrations AS oi 
    LEFT JOIN dm_channels AS dmc
    ON dmc.participant_id = oi.integration_id
    WHERE oi.is_active = true
    AND dmc.channel_id = %s;
"""

fetch_agent_details_by_preshared_key = """
    SELECT oi.integration_id AS id, json_url, oi.org_id
    FROM "organisation_integrations" AS oi 
    WHERE oi.is_active=TRUE
    AND oi.pre_shared_key=%s
"""

fetch_api_key = """
    SELECT 
        (cis.setting_entry::jsonb -> 'auth_credentials' ->> 'agent_api_key') AS agent_api_key
    FROM 
        custom_integrations_settings AS cis
    INNER JOIN 
        dm_channels AS dmc 
    ON 
        cis.integration_id = dmc.participant_id
    WHERE 
        dmc.channel_id = %s;
"""

fetch_api_key_from_agent_id = """
    SELECT pre_shared_key as api_key from organisation_integrations where integration_id=%s;
"""

fetch_agent_details_by_ids = """
    SELECT oi.integration_id AS id, oi.app_name as name, oi.app_url as url, oi.capabilities, oi.skills, oi.pre_shared_key, cis.setting_entry as settings
    FROM "organisation_integrations" AS oi
    LEFT JOIN "custom_integrations_settings" AS cis
        ON oi.integration_id = cis.integration_id
    WHERE oi.is_active = TRUE
    AND oi.integration_id::text IN ({placeholders});
"""

base_fetch_workflow = """
    SELECT 
        w.id,
        w.name,
        w.description,
        w.tags,
        w.meta,
        w.flow_connections as connections,
        w.settings,
        w.agents
    FROM 
        channel_workflows AS cw
    INNER JOIN 
        workflows AS w 
        ON cw.workflow_id = w.id
"""

fetch_workflow_by_channel_id = f"""
    {base_fetch_workflow}
    WHERE 
        cw.channel_id = %s;
"""

fetch_workflow_by_id = f"""
    {base_fetch_workflow}
    WHERE 
        w.id = %s;
"""


fetch_organisation_id_by_channel_id = "select organisation_id from channels where id=%s"
fetch_org_id_by_dm_channel_id = "select org_id from dm_channels where channel_id=%s"

check_that_channel_is_regular_type = ""
