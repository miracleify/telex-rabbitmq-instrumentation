import asyncio
from telex_queue_processor.main import handle_a2a_push_notification


class TestAgentPushNotification:
    def __init__(self):
        pass

    async def run_scenario(self):
        """Run a single scenario."""
        
        await handle_a2a_push_notification()

if __name__ == "__main__":
    push_notification_test = TestAgentPushNotification()
    asyncio.run(push_notification_test.run_scenario())
