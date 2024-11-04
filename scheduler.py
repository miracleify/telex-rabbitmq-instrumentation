import requests
from apscheduler.schedulers.blocking import BlockingScheduler

scheduler = BlockingScheduler()


monitored_urls = {
    "every 30 seconds": [
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://youtube.com",
            "interval": "every 30 seconds",
        },
    ],
    "every 1 minute": [
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://twitter.com",
            "interval": "every 1 minute",
        },
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://aiforhomework.com",
            "interval": "every 1 minute",
        },
    ],
    "every 10 minutes": [
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://osinachi.me",
            "interval": "every 10 minutes",
        },
    ],
    "every 1 hour": [
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://facebook.com",
            "interval": "every 1 hour",
        },
    ],
    "every 15 minutes": [
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://telex.im",
            "interval": "every 15 minutes",
        },
    ],
    "every 2 minutes": [
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://remote.bingo",
            "interval": "every 2 minutes",
        },
    ],
    "every 30 minutes": [
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://delve.fun",
            "interval": "every 30 minutes",
        },
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://hng.tech",
            "interval": "every 30 minutes",
        },
    ],
    "every 5 minutes": [
        {
            "target": "https://system-integration.telex.im/uptime-monitor/",
            "url": "https://tifi.tv",
            "interval": "every 5 minutes",
        },
    ],
}


def send_to_integration(job_id):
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

    interval = job_to_interval.get(job_id)
    if interval:
        urls_to_monitor = monitored_urls.get(interval, [])
        for entry in urls_to_monitor:
            print(f"Sending to {entry['url']} with target {entry['target']}")


scheduler.add_job(send_to_integration, "interval", seconds=30, id="job_30_seconds", args=["job_30_seconds"])
scheduler.add_job(send_to_integration, "interval", minutes=1, id="job_1_minute", args=["job_1_minute"])
scheduler.add_job(send_to_integration, "interval", minutes=2, id="job_2_minutes", args=["job_2_minutes"])
scheduler.add_job(send_to_integration, "interval", minutes=5, id="job_5_minutes", args=["job_5_minutes"])
scheduler.add_job(send_to_integration, "interval", minutes=10, id="job_10_minutes", args=["job_10_minutes"])
scheduler.add_job(send_to_integration, "interval", minutes=15, id="job_15_minutes", args=["job_15_minutes"])
scheduler.add_job(send_to_integration, "interval", minutes=30, id="job_30_minutes", args=["job_30_minutes"])
scheduler.add_job(send_to_integration, "interval", hours=1, id="job_1_hour", args=["job_1_hour"])
scheduler.add_job(send_to_integration, "interval", hours=6, id="job_6_hours", args=["job_6_hours"])
scheduler.add_job(send_to_integration, "cron", hour=18, minute=0, id="job_daily_6pm", args=["job_daily_6pm"])  # every day at 6 pm
scheduler.add_job(send_to_integration, "cron", hour=0, minute=0, id="job_daily_12am", args=["job_daily_12am"])  # every day at 12 am

scheduler.start()



'''
Sending to https://youtube.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://youtube.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://twitter.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://aiforhomework.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://youtube.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://youtube.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://remote.bingo with target https://system-integration.telex.im/uptime-monitor/
Sending to https://twitter.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://aiforhomework.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://youtube.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://youtube.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://twitter.com with target https://system-integration.telex.im/uptime-monitor/
Sending to https://aiforhomework.com with target https://system-integration.telex.im/uptime-monitor/
'''