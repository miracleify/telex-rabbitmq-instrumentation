import jwt
from typing import Optional
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from telex_queue_processor.config.app_config import AppConfig
from centrifuge import Client
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.config.structlogging import log
from centrifuge import (
    Client,
    ClientEventHandler,
    ConnectedContext,
    ConnectingContext,
    DisconnectedContext,
    ErrorContext,
    Subscription,
    ServerSubscribedContext,
    ServerSubscribingContext,
    ServerUnsubscribedContext,
    ServerPublicationContext,
    ServerJoinContext,
    SubscriptionEventHandler,
    SubscribingContext,
    UnsubscribedContext,
    JoinContext,
    LeaveContext,
    SubscribedContext,
    PublicationContext,
    SubscriptionErrorContext,
    ServerLeaveContext,
)
from centrifuge.exceptions import DuplicateSubscriptionError


class ClientEventLoggerHandler(ClientEventHandler):
    """Check out comments of ClientEventHandler methods to see when they are called."""

    async def on_connecting(self, ctx: ConnectingContext) -> None:
        log.info("connecting: %s", ctx=ctx)

    async def on_connected(self, ctx: ConnectedContext) -> None:
        log.info("connected: %s", ctx=ctx)

    async def on_disconnected(self, ctx: DisconnectedContext) -> None:
        log.info("disconnected: %s", ctx=ctx)

    async def on_error(self, ctx: ErrorContext) -> None:
        log.error("client error: %s", ctx=ctx)

    async def on_subscribed(self, ctx: ServerSubscribedContext) -> None:
        log.info("subscribed server-side sub: %s", ctx=ctx)

    async def on_subscribing(self, ctx: ServerSubscribingContext) -> None:
        log.info("subscribing server-side sub: %s", ctx=ctx)

    async def on_unsubscribed(self, ctx: ServerUnsubscribedContext) -> None:
        log.info("unsubscribed from server-side sub: %s", ctx=ctx)

    async def on_publication(self, ctx: ServerPublicationContext) -> None:
        log.info("publication from server-side sub: %s", ctx.pub.data)

    async def on_join(self, ctx: ServerJoinContext) -> None:
        log.info("join in server-side sub: %s", ctx=ctx)

    async def on_leave(self, ctx: ServerLeaveContext) -> None:
        log.info("leave in server-side sub: %s", ctx=ctx)


class SubscriptionEventLoggerHandler(SubscriptionEventHandler):
    """Check out comments of SubscriptionEventHandler methods to see when they are called."""

    async def on_subscribing(self, ctx: SubscribingContext) -> None:
        log.info("subscribing: %s", ctx)

    async def on_subscribed(self, ctx: SubscribedContext) -> None:
        log.info("subscribed: %s", ctx)

    async def on_unsubscribed(self, ctx: UnsubscribedContext) -> None:
        log.info("unsubscribed: %s", ctx)

    async def on_publication(self, ctx: PublicationContext) -> None:
        log.info("publication: %s", ctx.pub.data)

    async def on_join(self, ctx: JoinContext) -> None:
        log.info("join: %s", ctx)

    async def on_leave(self, ctx: LeaveContext) -> None:
        log.info("leave: %s", ctx)

    async def on_error(self, ctx: SubscriptionErrorContext) -> None:
        log.error("subscription error: %s", ctx)


class CentrifugeService:
    def __init__(self, config: AppConfig):
        self.config = config
        self.user_id = config.centrifuge_generic_user_id
        self.client = Client(
            "wss://api.telex.im/centrifugo/connection/websocket",
            get_token=self._get_client_token,
            use_protobuf=False,
            events=ClientEventLoggerHandler(),
        )
        self.subscriptions: dict[str, Subscription] = {}

    def _make_token(self, payload: dict) -> str:
        return jwt.encode(
            {**payload, "exp": datetime.now(timezone.utc) + timedelta(hours=2)},
            self.config.centrifuge_hmac_secret,
            algorithm="HS256",
        )

    async def _get_client_token(self) -> str:
        return self._make_token({"sub": self.user_id})

    async def _get_subscription_token(self, channel: str) -> str:
        return self._make_token({"sub": self.user_id, "channel": channel})

    def handle_final_sub(self, sub: Subscription, channel: str) -> bool:
        if sub:
            self.subscriptions[channel] = sub
            print(f"✅ Connected and subscribed to channel: {channel}")
            return True

        return False

    async def connect(self, channel: str) -> bool:
        """
        Connect to Centrifugo and subscribe to a channel.

        Returns a boolean of connection state
        """

        await self.client.connect()

        if self.subscriptions.get(channel):
            return self.subscriptions.get(channel)

        try:
            sub = self.client.new_subscription(
                channel,
                get_token=self._get_subscription_token,
            )
            await sub.subscribe()
        except DuplicateSubscriptionError:
            sub: Subscription = self.client.get_subscription(channel)
            await sub.subscribe()
        except:
            await self.client.disconnect()
        finally:
            return self.handle_final_sub(sub, channel)

    @asynccontextmanager
    async def session(self, channel: str):
        """Async context manager to handle connect → send → disconnect flow."""
        try:
            await self.connect(channel)

            yield
        finally:
            await self.disconnect()

    async def send_dm_message(
        self, standard_msg: TelexStandardFormatModel, thread_id: Optional[str]
    ):
        """Send a message using the current subscription."""
        channel_id = standard_msg.channel_id
        sub = self.subscriptions.get(channel_id)

        if not sub:
            await self.connect(channel_id)
            sub = self.subscriptions.get(channel_id)

        if not sub:
            raise RuntimeError(
                f"Not connected. Call `connect({channel_id})` first."
            )
        
        # log.info("Streamed Avatar url", url=standard_msg.avatar_url)
        # log.info("Streamed thread id", t=thread_id if thread_id else standard_msg.thread_id)

     
        data = {
            "channel_id": channel_id,
            "full_name": standard_msg.agent_name,
            "username": standard_msg.agent_name,
            "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            # "created_at": "2025-08-25T11:54:16Z",
            "updated_at": "",
            "email": "agent",
            "streaming": True,
            "avatar_url": standard_msg.avatar_url,
            "type": "message",
            "message": standard_msg.message,
            "thread_id": thread_id if thread_id else standard_msg.thread_id,
            "org_id": "",
            "user_id": standard_msg.user_id,
            "media": [],
            "user_type": "bot",
            "state": "",
        }

        try:
            await sub.publish(data=data)
        except Exception as e:
            log.error("Failed to publish", str(e))

    async def disconnect(self):
        """Disconnect from Centrifugo."""
        await self.client.disconnect()
        self.subscriptions.clear()
        print("🔌 Disconnected from Centrifugo")


from telex_queue_processor.config.app_config import config
from telex_queue_processor.utils.async_utils import iterated_string 

from uuid import uuid4

async def main():
    service = CentrifugeService(config)
    channel = "0198fc52-891f-7cfa-88d6-6b0fc908d676"
    thread_id = str(uuid4())
    message_text = "za test"

    data = {
        "channel_id": channel,
        "full_name": "Jungo",
        "username": "Jungo",
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "updated_at": "",
        "email": "agent",
        "avatar_url": "https://media.telex.im/telexstagingbucket/public/file-uploads/a813d16c0b70651dac4916391fde797dee612336cf24a5e226a611d285383a11.png",
        "type": "message",
        "message": message_text,
        "thread_id": thread_id,
        "org_id": "",
        "user_id": "019898b4-0e25-758e-949e-a49963fb4225",
        "media": [],
        "user_type": "bot",
        "state": None,
    }

    standard_msg = TelexStandardFormatModel(**data)

    await service.connect(channel)

    message = "Once a fool, forever a fool"
    async for char in iterated_string(message):
        standard_msg.message = char
        await service.send_dm_message(standard_msg)
        
    from telex_queue_processor.core.helpers_dir.message_sender import MessageSender
    from telex_queue_processor.services.http_client import HttpClient

    http_client = HttpClient()

    message_sender = MessageSender(config=config, logger=log, http_client=http_client)

    standard_msg.message = message
    message_sender.send_to_dm_channel(standard_msg)

    await service.disconnect()

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
