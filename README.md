# Telex Queue Processor

A Queue Processor for telex integrations that works on data from telex queues. This project builds on top of `aio-celery`. `aio-celery` is an async runner for celery that allows for

## System Design

![System Design Diagram](design_diagram/Telex_Queue_Processor_System_Design.png)


## Application Parts

1. Queue entrypoint
2. Test files
3. Bash script runner

## Running the application

To run the application ensure you follow the follow steps to the later

1. Install dependencies using `uv`
1. Obtain your .env values
1. Source the virtual environment
1. Run the aio-celery application

    ```sh
    aio_celery worker telex_queue_processor.main:app -Q dummy_queue_staging
    ```
1. Publish an item to the queue 

## Unit testing parts of the application

Running the application could require a lot of work. A better way to proceed is unit testing. Say you want to unit-test the `handle_direct_message` entrypoint, you should create a new file in the ignored folder, e.g., `ignored/test_dm.py`. In the file, you simply need to import the required function and pass data to it like so:

```py
raw = {
    "args": [
        {
            
            "agent_id": "01990b4b-d59f-73f9-96c1-b0b65eada750",
            "channel_id": "01990b4b-e999-73f9-80c8-ecde1e7a5b0a",
            "message_content": {
                "channel_id": "01990b4b-e999-73f9-80c8-ecde1e7a5b0a",
                "is_channel_conversation": False,
                "media": [],
                "mentions": [],
                "message": "Yo fool",
                "org_id": "0192143b-1ab8-7a42-85eb-82b2dd86f08e",
                "thread_id": "0198a3f3-500a-7d13-b6ef-a3a140150eb8",
                "type": "message/thread",
                "user_id": "0192142c-02cc-7a41-b8bf-d0b7dc73d91b",
            },
            "org_id": "0192143b-1ab8-7a42-85eb-82b2dd86f08e",
            "return_url": "https://api.staging.telex.im/api/v1/dms/bot-dm-response",
        }
    ],
    "task": "telex_queue_processor.handle_direct_message",
}

import asyncio
from telex_queue_processor.main import handle_direct_message

async def main():
    await handle_direct_message(raw["args"][0])

asyncio.run(main())
```

With this done, you can run the file without the need of celery. 

```sh
uv run -m ignored.test_dm
```


## Database Migrations

We use Alembic for database migrations.

### Create a new migration

```sh
make alembic_revision msg="your message here"
```

Example:

```sh
make alembic_revision msg="add workflow execution tables"
```

### Apply migrations (upgrade to latest)

```sh
make alembic_upgrade
```

### Rollback last migration

```sh
uv run alembic --config telex_queue_processor/core/datastorage/alembic.ini downgrade -1
```


## A2A Node Execution

Telex uses A2A to communicate with external agents. 

When telex communicates with external intelligent systems, it sends the likely message as the first part of a list, and the last 20 messages a the second part. This second part is embedded in an A2A Datapart. Now, a remote intelligent agent can pick up the data part and use as much of it as needed in their message processing.
