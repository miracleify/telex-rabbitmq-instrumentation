queue_input = [
    [
        {
            "channel_id": "019a49bb-0636-7814-a46e-964f17e2bd34",
            "message_content": {
                "jsonrpc": "2.0",
                "result": {
                    "id": "test-task-123",
                    "contextId": "test-user-456",
                    "status": {
                        "state": "completed",
                        "message": {
                            "kind": "message",
                            "role": "agent",
                            "parts": [
                                {
                                    "kind": "text",
                                    "text": "✅ **Setup Complete!**\n\nYour budget tracker: https://docs.google.com/spreadsheets/d/test123",
                                }
                            ],
                            "messageId": "msg-789",
                            "taskId": "test-task-123",
                        },
                    },
                    "artifacts": [],
                    "history": [],
                    "kind": "task",
                },
                "id": "test-task-123",
            },
            "return_url": "https://api.telex.im/v1/webhooks/backend-queue/return",
            "route_type": "a2a_direct_message",
        }
    ],
    {},
    {"chain": None},
]



import asyncio
from telex_queue_processor.main import handle_a2a_push_notification


async def main():
    out = await handle_a2a_push_notification(queue_input[0][0])
    print(out)
    
asyncio.run(main())