from aio_celery import Celery
from datetime import timedelta

from telex_queue_processor.config.app_config import AppConfig

config = AppConfig()


app = Celery("telex_queue_processor")
# app.conf.timezone = "Africa/Lagos"

app.conf.broker_url = config.celery_broker_url
app.conf.task_ignore_result = True
app.conf.task_default_queue = config.main_queue
app.conf.task_soft_time_limit = 60

# Configure beat schedule
app.conf.beat_schedule = {
    "fetch_scheduled_tasks": {
        "task": "telex_queue_processor.fetch_scheduled_tasks",
        "schedule": timedelta(minutes=1)
    },
    # "poll-pending-tasks": {
    #     "task": "telex_queue_processor.poll_pending_tasks",
    #     "schedule": timedelta(seconds=5),
    # },
    # Uncomment these when ready to enable
    # "refetch-interval-integrations": {
    #     "task": "telex_queue_processor.refetch_integrations",
    #     "schedule": timedelta(minutes=1),
    # },
    # "execute-interval-integrations": {
    #     "task": "telex_queue_processor.execute_interval_integrations",
    #     "schedule": timedelta(minutes=1),
    # },
}
