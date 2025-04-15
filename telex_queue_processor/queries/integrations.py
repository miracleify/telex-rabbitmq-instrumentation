fetch_integration_by_channel_id = """
    SELECT DISTINCT ON (oci.integration_id, oci.channel_id) 
        oci.channel_id,
        cis.setting_entry,
        oi.json_url
    FROM "organisation_channels_integrations" AS oci
    LEFT JOIN "custom_integrations_settings" AS cis 
        ON cis.integration_id = oci.integration_id
    LEFT JOIN "organisation_integrations" AS oi 
        ON oci.integration_id = oi.integration_id
    WHERE oci.channel_id = %s
        AND oi.json_url IS NOT NULL
        AND oci.is_active = TRUE
        AND oi.is_active = TRUE
    ORDER BY oci.integration_id, oci.channel_id, oci.updated_at DESC;
    """

fetch_channel_id_by_webhook_slug = """
    SELECT channel_id FROM "webhooks" WHERE webhook_slug = %s LIMIT 1
"""

fetch_integration_by_webhook_slug = """
    SELECT DISTINCT ON (oci.integration_id, oci.channel_id) 
        oci.channel_id,
        cis.setting_entry,
        oi.json_url
    FROM "organisation_channels_integrations" AS oci
    LEFT JOIN "custom_integrations_settings" AS cis 
        ON cis.integration_id = oci.integration_id
    LEFT JOIN "organisation_integrations" AS oi 
        ON oci.integration_id = oi.integration_id
    WHERE oci.channel_id = (
        SELECT channel_id FROM "webhooks" WHERE webhook_slug = %s LIMIT 1
    )
    AND oi.json_url IS NOT NULL
    AND oci.is_active = TRUE
    AND oi.is_active = TRUE
    ORDER BY oci.integration_id, oci.channel_id, oci.updated_at DESC;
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
        AND cis.setting_entry::TEXT ILIKE '%"interval"%'
    ORDER BY oci.integration_id, oci.channel_id, oci.updated_at DESC;
"""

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
    SELECT json_url, setting_entry 
    FROM "organisation_integrations" AS oi 
    LEFT JOIN "custom_integrations_settings" AS cis 
        ON oi.integration_id=cis.integration_id 
    WHERE oi.integration_id::text LIKE %s;
"""
