from apscheduler.schedulers.background import BackgroundScheduler

class IntervalIntegration:
    job_to_interval = {
        "job_30_seconds": "every 30 seconds",
        "job_1_minute": "every 1 minute",
        "job_2_minutes": "every 2 minutes",
        "job_5_minutes": "every 5 minutes",
        "job_10_minutes": "every 10 minutes",
        "job_15_minutes": "every 15 minutes",
        "job_30_minutes": "every 30 minutes",
        "job_1_hour": "every 1 hour",
        "job_6_hours": "every 6 hours",
        "job_daily_6pm": "every day at 6 pm",
        "job_daily_12am": "every day at 12 am",
    }

    def __init__(self):
        self.integrations = []
        self.is_running = False
        self.scheduler = BackgroundScheduler()

        # if not self.is_running:
        #     self.scheduler.start()
        #     self.is_running = True

    def update_integrations(self, new_integrations):
        self.integrations = new_integrations
        print(new_integrations)