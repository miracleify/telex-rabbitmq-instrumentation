import asyncio
import json
import uuid
import aio_pika

from telex_queue_processor.config.app_config import config


async def main():
    connection = await aio_pika.connect_robust(config.celery_broker_url)
    async with connection:
        channel = await connection.channel()
        queue_name = config.main_queue
        await channel.declare_queue(queue_name, durable=True)

        arg_payload = {
            "agent_id": "019898b4-0e25-758e-949e-a49963fb4225",
            "channel_id": "019898c4-7a58-7592-b725-50226be49878",
            "message_content": {
                "channel_id": "019898c4-7a58-7592-b725-50226be49878",
                "is_channel_conversation": False,
                "media": [],
                "mentions": [],
                "message": "<p class=\"tracking-wide\">love you</p><p class=\"tracking-wide\"></p>",
                "org_id": "0192143b-1ab8-7a42-85eb-82b2dd86f08e",
                "thread_id": "0198c3be-4f0a-7af8-9c78-dd65e8f4c0ca",
                "type": "message/thread",
                "user_id": "0192142c-02cc-7a41-b8bf-d0b7dc73d91b"
            },
            "org_id": "0192143b-1ab8-7a42-85eb-82b2dd86f08e",
            "return_url": "https://api.staging.telex.im/api/v1/dms/bot-dm-response"
        }

        # Celery body = [args, kwargs, options]
        body = json.dumps([[arg_payload], {}, {
            "chain": None
        }]).encode()

        task_id = str(uuid.uuid4())
        headers = {
            "id": task_id,
            "task": "telex_queue_processor.handle_direct_message",
            "kwargsrepr": "{}",
            "root_id": task_id,
            "parent_id": None,
            "eta": None,
            "retries": 0,
            "group": None,
            "ignore_result": True,
            "timelimit": [60]
        }

        await channel.default_exchange.publish(
            aio_pika.Message(
                body=body,
                content_type="application/json",
                content_encoding="utf-8",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                headers=headers
            ),
            routing_key=queue_name,
        )

        print("Published valid Celery message to queue:", queue_name)


if __name__ == "__main__":
    asyncio.run(main())
