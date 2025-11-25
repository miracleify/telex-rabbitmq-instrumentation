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

