import os


def validate_environment():
    required_vars = {
        "CELERY_BROKER_URL": os.getenv("CELERY_BROKER_URL"),
        "CELERY_BACKEND_URL": os.getenv("CELERY_BACKEND_URL"),
        "MAIN_QUEUE": os.getenv("MAIN_QUEUE"),
        "PROCESSED_INTERVALS_QUEUE": os.getenv("PROCESSED_INTERVALS_QUEUE"),
        "REDIS_PORT": os.getenv("REDIS_PORT"),
        "REDIS_DB": os.getenv("REDIS_DB"),
        "APP_ENV": os.getenv("APP_ENV"),
        "MAIN_QUEUE_CONCURRENCY": os.getenv("MAIN_QUEUE_CONCURRENCY"),
        "PROCESSED_INTERVALS_QUEUE_CONCURRENCY": os.getenv(
            "PROCESSED_INTERVALS_QUEUE_CONCURRENCY"
        ),
        "TELEX_ENCRYPTION_KEY": os.getenv("TELEX_ENCRYPTION_KEY"),
    }

    missing_vars = [key for key, value in required_vars.items() if value is None]

    if missing_vars:
        raise RuntimeError(
            f"Missing required environment variables: {', '.join(missing_vars)}"
        )

    return required_vars
