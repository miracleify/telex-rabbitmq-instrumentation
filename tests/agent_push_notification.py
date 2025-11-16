import asyncio
from telex_queue_processor.main import handle_a2a_push_notification


class TestAgentPushNotification:
    async def run_scenario(self):
        test_data = {
    "channel_id": "019a8d7e-6857-78ef-ad91-d843864fd474",
    "message_content": {
        "jsonrpc": "2.0",
        "id": "response-123",
        "result": {
            "kind": "message",
            "role": "user",
            "parts": [
                {
                    "kind": "text",
                    "text": "Hello, How are you doing today?"
                }
            ],
            "messageId": "msg-001",
            "taskId": "task-001",
            "contextId": "ctx-123",
            "metadata": {}
        }
    }
}

        await handle_a2a_push_notification(test_data)


if __name__ == "__main__":
    asyncio.run(TestAgentPushNotification().run_scenario())
