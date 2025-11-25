# Base Alembic command
ALEMBIC = uv run alembic --config telex_queue_processor/core/datastorage/alembic.ini

# Create a new revision with a message: make revision msg="init"
alembic_revision:
ifndef msg
	$(error You must provide a msg. Usage: make revision msg="your message")
endif
	$(ALEMBIC) revision --autogenerate -m "$(msg)"

# Upgrade to head
alembic_upgrade:
	$(ALEMBIC) upgrade head

# Downgrade by one
alembic_downgrade:
	$(ALEMBIC) downgrade head
