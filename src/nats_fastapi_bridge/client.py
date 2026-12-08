"""Request/reply over NATS JetStream for FastAPI apps."""

import asyncio
import json
import logging

import nats
from nats.aio.client import Client

REPLY_HEADER = "X-Reply-To"

log = logging.getLogger(__name__)


class BridgeError(Exception):
    """Something went wrong talking to the downstream service."""

    def __init__(self, message: str, status: int = 502):
        super().__init__(message)
        self.status = status


class BridgeTimeout(BridgeError):
    def __init__(self, subject: str, timeout: float):
        super().__init__(f"no reply from {subject} after {timeout}s", status=504)


class NatsBridge:
    """
    Publish JSON to a JetStream subject and wait for a reply.

    Uses the X-Reply-To inbox pattern: create a temp inbox, subscribe,
    publish the message with the inbox in headers, wait for a response.
    """

    def __init__(
        self,
        url: str = "nats://localhost:4222",
        stream: str = "ML_REQUESTS",
        name: str = "fastapi-bridge",
    ):
        self._url = url
        self._stream = stream
        self._name = name
        self._nc: Client | None = None
        self._js = None

    async def connect(self):
        self._nc = await nats.connect(
            self._url,
            name=self._name,
            max_reconnect_attempts=10,
            reconnect_time_wait=2,
        )
        self._js = self._nc.jetstream()
        log.info("connected to %s", self._url)

    async def close(self):
        if self._nc and not self._nc.is_closed:
            await self._nc.drain()
            log.info("disconnected")

    async def request(
        self,
        subject: str,
        payload: dict,
        timeout: float = 30.0,
    ) -> dict:
        """Publish to JetStream and wait for the reply."""
        if self._nc is None or self._nc.is_closed:
            raise BridgeError("not connected -- call connect() first")

        inbox = self._nc.new_inbox()
        sub = await self._nc.subscribe(inbox)

        data = json.dumps({"body": payload}).encode()
        headers = {REPLY_HEADER: inbox}

        # publish to JetStream with the reply inbox in headers
        ack = await self._js.publish(subject, data, headers=headers)
        log.debug("published to %s (seq=%d)", subject, ack.seq)

        try:
            msg = await asyncio.wait_for(sub.next_msg(), timeout=timeout)
        except TimeoutError:
            raise BridgeTimeout(subject, timeout)
        finally:
            await sub.unsubscribe()

        resp = json.loads(msg.data)

        if "error" in resp:
            raise BridgeError(
                resp["error"],
                status=resp.get("status", 502),
            )

        status = resp.get("status", 200)
        if status >= 400:
            body = resp.get("body", "downstream error")
            msg_text = body if isinstance(body, str) else json.dumps(body)
            raise BridgeError(msg_text, status=status)

        return resp.get("body", resp)

    # context manager for clean startup/shutdown
    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, *exc):
        await self.close()
