from telex_queue_processor.models.integrations import Integration
from telex_queue_processor.core.database import fetch_rows

def new_message_task(data):
    channel_id = data['channel_id']
    message_content = data['message_content']
    return_url = data['return_url']


    logger.info("Abeg this thing should work")
    if not(channel_id):
        return "No channel id supplied, exiting early"
    
    query = f"""
SELECT DISTINCT ON (oci.integration_id, oci.channel_id) 
    oci.is_active, 
    cis.setting_entry,
    oi.json_url
FROM "organisation_channels_integrations" AS oci
LEFT JOIN "custom_integrations_settings" AS cis 
    ON cis.integration_id = oci.integration_id
LEFT JOIN "organisation_integrations" AS oi 
    ON oci.integration_id = oi.integration_id
WHERE oci.channel_id = %s
    AND oi.json_url IS NOT NULL
    AND oci.is_active = '1'
ORDER BY oci.integration_id, oci.channel_id, oci.updated_at DESC;
"""

    cache_key = f"handle_new_message:{channel_id}"

    if cache_key in cache:
        integrations = cache[cache_key]
        logger.info("integration in cache already lol")
    else:
        integrations = fetch_rows(query=query, model_class=Integration, params=(channel_id,))
        cache[cache_key] = integrations

    
    integrations = fetch_rows(query=query, model_class=Integration, params=(channel_id,))

    for integration in integrations:
        integration.json_url

if __name__ == "__main__":
    new_message_task()