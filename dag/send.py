import pika
import json
from datetime import datetime

rabbitmq_url = 'amqp://telexadmin:lovelybonds@49.12.208.6:5672/telexvhost'

params = pika.URLParameters(rabbitmq_url)
connection = pika.BlockingConnection(params)
channel = connection.channel()

exchange_name = 'telex_topic_exchange'
# channel.exchange_declare(exchange=exchange_name, exchange_type='topic', durable=True)

message_data = {
    "args": [
        {
            "channel": "019270ac-31d7-7caa-918f-f315bd377a41",
            "integration": {
                "id": "01922d60-bc9b-7a58-b8da-ba8d616d6e10",
                "is_filter": False,
                "name": "Slack",
                "target_url": "https://system-integration.telex.im/slack.json"
            },
            "message_content": {
                "event_name": "test",
                "message": "test_webhook_url",
                "status": "success",
                "username": "collins"
            },
            "settings": {
                "settings": {
                    "id": "019270c8-caca-7caa-8f67-48071a5d8d22",
                    "org_id": "",
                    "integration_id": "01922d60-bc9b-7a58-b8da-ba8d616d6e10",
                    "form_field_value": "",
                    "form_field_label": "",
                    "created_at": datetime.utcnow().isoformat() + 'Z',
                    "updated_at": datetime.utcnow().isoformat() + 'Z'
                }
            }
        }
    ],
    "task": "telex_queue_processor.output_integrations"
}

message = json.dumps(message_data)

routing_keys = [
    'telex_queue_processor.output_integrations',
    # 'telex_queue_processor.filter_integrations'
]

for routing_key in routing_keys:
    channel.basic_publish(
        exchange=exchange_name,
        routing_key=routing_key,
        body=message,
        properties=pika.BasicProperties(
            delivery_mode=2, 
        )
    )
    print(f"Message sent to exchange {exchange_name} with routing key {routing_key}")

connection.close()
