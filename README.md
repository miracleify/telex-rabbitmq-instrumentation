# Telex Queue Processor

A Queue Processor for telex integrations that works on data from telex queues. This project builds on top of `aio-celery`. `aio-celery` is an async runner for celery that allows for 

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