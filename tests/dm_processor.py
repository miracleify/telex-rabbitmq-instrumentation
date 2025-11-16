import asyncio
from telex_queue_processor.config.app_config import config
from telex_queue_processor.config.container import ServiceContainer
from telex_queue_processor.features.message_processing.dm_processor import DMContext

container = ServiceContainer(config)
msg_srv = container.get_message_service()


class DMProcessTests:
    def __init__(self):
        self.check_should_run = msg_srv.dm_processor._check_should_run

        # Nigerian-context scenarios
        self.scenarios = [
            {
                "history_list": [
                    {"role": "user", "content": "How much is the dollar to naira exchange rate today?"}
                ],
                "workflow": {
                    "name": "currency_converter",
                    "description": "fetches live currency exchange rates for Nigerian Naira",
                },
            },
            {
                "history_list": [
                    {"role": "user", "content": "Buy ₦1000 MTN airtime for my number 0803XXXXXXX."}
                ],
                "workflow": {
                    "name": "airtime_topup",
                    "description": "handles mobile airtime and data purchases for Nigerian networks",
                },
            },
            {
                "history_list": [
                    {"role": "user", "content": "Remind me to pay my NEPA bill before Friday."}
                ],
                "workflow": {
                    "name": "bill_reminder",
                    "description": "sets reminders for Nigerian utility and electricity bills",
                },
            },
            {
                "history_list": [
                    {"role": "user", "content": "Find me the nearest Jumia pickup station in Ikeja."}
                ],
                "workflow": {
                    "name": "location_finder",
                    "description": "locates nearby delivery or service points in Nigerian cities",
                },
            },
            {
                "history_list": [
                    {"role": "user", "content": "What's the latest update on ASUU strike?"}
                ],
                "workflow": {
                    "name": "news_tracker",
                    "description": "fetches current Nigerian education and labor-related news updates",
                },
            },
        ]

    async def run_scenario(self, scenario):
        """Run a single scenario."""
        dm_context = DMContext.create_new()
        workflow = scenario["workflow"]
        dm_context.agent.workflow.name = workflow["name"]
        dm_context.agent.workflow.description = workflow["description"]

        history_list = scenario["history_list"]
        print(f"🔹 Running scenario: {workflow['name']}")

        await self.check_should_run(
            history_list=history_list,
            dm_context=dm_context,
            has_workflow=True
        )

    async def test_should_run_parallel(self):
        """Run all scenarios concurrently using asyncio.gather."""
        tasks = [self.run_scenario(scenario) for scenario in self.scenarios]
        await asyncio.gather(*tasks)


if __name__ == "__main__":
    dm_processor_tests = DMProcessTests()
    asyncio.run(dm_processor_tests.test_should_run_parallel())
