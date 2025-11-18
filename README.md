# Telex Queue Processor

A Queue Processor for telex integrations that works on data from telex queues. This project builds on top of `aio-celery`. `aio-celery` is an async runner for celery that allows for

## System Design

![System Design Diagram](design_diagram/Telex_Queue_Processor_System_Design.png)


## Application Parts

1. Queue entrypoint
2. Test files
3. Bash script runner

### Prerequisites

This project uses `uv` for dependency management, and requires **RabbitMQ** and **Redis** as Message broker and cache management respectively.

#### 1. Install `uv`

`uv` is a fast Python package installer and resolver. Choose the installation method for your operating system:

**Linux (Debian/Ubuntu/CentOS/RHEL/Fedora/macOS):**
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh

# Verify installation
uv --version
```


**Windows (PowerShell):**
```powershell
# Using PowerShell
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"

# Verify installation
uv --version
```

#### 2. Install RabbitMQ

RabbitMQ is the message broker used by Celery for task queueing.

**Linux (Debian/Ubuntu):**
```bash
# Install RabbitMQ
sudo apt-get update
sudo apt-get install -y rabbitmq-server

# Start and enable RabbitMQ
sudo systemctl start rabbitmq-server
sudo systemctl enable rabbitmq-server

# Verify RabbitMQ is running
sudo systemctl status rabbitmq-server

# Check RabbitMQ version
sudo rabbitmqctl version
```

**Linux (CentOS/RHEL/Fedora):**
```bash
# Install RabbitMQ
sudo dnf install -y rabbitmq-server

# Start and enable RabbitMQ
sudo systemctl start rabbitmq-server
sudo systemctl enable rabbitmq-server

# Verify RabbitMQ is running
sudo systemctl status rabbitmq-server

# Check RabbitMQ version
sudo rabbitmqctl version
```

**macOS:**
```bash
# Install RabbitMQ using Homebrew
brew install rabbitmq

# Start RabbitMQ
brew services start rabbitmq

# Verify RabbitMQ is running
brew services list

# Check RabbitMQ version
rabbitmqctl version
```

#### 3. Install Redis

Redis is used for caching and session management.

**Linux (Debian/Ubuntu):**
```bash
# Install Redis
sudo apt-get update
sudo apt-get install -y redis-server

# Start and enable Redis
sudo systemctl start redis-server
sudo systemctl enable redis-server

# Verify Redis is running
sudo systemctl status redis-server

# Test Redis connection
redis-cli ping
```

**Linux (CentOS/RHEL/Fedora):**
```bash
# Install Redis
sudo dnf install -y redis

# Start and enable Redis
sudo systemctl start redis
sudo systemctl enable redis

# Verify Redis is running
sudo systemctl status redis

# Test Redis connection
redis-cli ping
```

**macOS:**
```bash
# Install Redis using Homebrew
brew install redis

# Start Redis
brew services start redis

# Verify Redis is running
brew services list

# Test Redis connection
redis-cli ping
```

#### 4. Install Project Dependencies with `uv sync`

Once `uv`, RabbitMQ, and Redis are installed and running:

```bash
# Install all project dependencies defined in pyproject.toml
uv sync

# Verify dependencies are installed
uv pip list
```

## Running the application

To run the application ensure you follow the follow steps to the later

1. Obtain your .env values
1. Source the virtual environment
1. Run the aio-celery application

    ```sh
    uv run aio_celery worker telex_queue_processor.main:app -Q dummy_queue_staging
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
