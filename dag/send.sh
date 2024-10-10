#!/bin/bash

# event_names=("process_discord_webhook" "process_slack_webhook" "process_github_webhook")
event_names=("output_integrations" "filter_integrations")

messages=(
    "Hello World! This is a comprehensive notification to inform you that the system is up and running smoothly. Please take a moment to review the latest updates."
    "New Notification! We are excited to announce that several features have been added to enhance your experience. Please check the official documentation for more details."
    "Update Available! A new update has been released that addresses various bugs and improves performance. We recommend you install it at your earliest convenience to benefit from these enhancements."
    "Action Required! Your immediate attention is needed regarding the recent changes in policy. Please review the attached document and confirm your understanding."
    "Attention! A critical update is necessary to maintain the security and integrity of your data. Failure to act may result in service disruptions. Please apply the update promptly."
)

usernames=("user1" "user2" "user3" "user4" "user5")

for i in {1..10}; do
    option=$(shuf -e "${event_names[@]}" -n 1)
    message=$(shuf -e "${messages[@]}" -n 1)
    status=$(shuf -e "success" "error" -n 1)
    username=$(shuf -e "${usernames[@]}" -n 1)

    request_data=$(cat <<EOF
{
    "properties": {
        "content_type": "application/json",
        "delivery_mode": 2,
    },
    "routing_key": "telex_queue_processor.output_integrations",
    "payload": "{\"task\": \"telex_queue_processor.output_integrations\", \"args\": [{\"integrations\":[\"https://api.telex.im/integrations/d8093odkjdiokld\"],\"message_content\":{\"event_name\": \"${option}\", \"message\": \"${message}\", \"status\": \"${status}\", \"username\": \"${username}\"}}]}",
    "payload_encoding": "string"
}
EOF
)

    response=$(curl -s -u telexadmin:lovelybonds \
         -H "Content-Type: application/json" \
         -X POST -d "$request_data" http://49.12.208.6:5672/api/exchanges/telexvhost/telex_topic_exchange/publish 2>&1)


    http_code=$(echo "$response" | tail -n1)
    body=$(echo "$response" | sed '$d')
    
    echo "Full curl output:"
    echo "$response"
    echo "HTTP Status Code: $http_code"
    echo "Response Body: $body"
    
    if [[ "$http_code" =~ ^[0-9]+$ ]] && [ "$http_code" -eq 200 ]; then
        echo "Request sent successfully!"
    else
        echo "Failed to send request. Please check the response for details."
    fi
    
    echo "----------------------------------------"
    
done