"""Redis Streams adapter for the MessageBus port."""

from collections.abc import AsyncIterator
import json
from typing import Any

from loguru import logger
import redis.asyncio as aioredis

from arb_bot.core.interfaces import MessageBus
from arb_bot.core.models import Quote


class RedisBus(MessageBus):
    """Async Redis Streams implementation of the MessageBus interface."""

    def __init__(
        self,
        redis_url: str = "redis://localhost:6379/0",
        stream: str = "market:quotes",
        maxlen: int = 10000,
        block_ms: int = 1000,
        client: aioredis.Redis | None = None,
    ) -> None:
        self._redis_url = redis_url
        self._stream = stream
        self._maxlen = maxlen
        self._block_ms = block_ms
        self._client: aioredis.Redis = (
            client
            if client is not None
            else aioredis.from_url(redis_url, decode_responses=True)
        )

    @staticmethod
    def serialize_quote(quote: Quote) -> str:
        """Serialize a Quote to JSON with Decimal fields encoded as strings."""
        payload: dict[str, Any] = {
            "exchange": quote.exchange,
            "symbol": quote.symbol,
            "bid_price": str(quote.bid_price),
            "bid_volume": str(quote.bid_volume),
            "ask_price": str(quote.ask_price),
            "ask_volume": str(quote.ask_volume),
            "timestamp_ms": quote.timestamp_ms,
        }
        return json.dumps(payload)

    @staticmethod
    def deserialize_quote(raw_json: str | bytes) -> Quote:
        """Deserialize JSON payload back into a Quote with Decimal fields."""
        if isinstance(raw_json, bytes):
            raw_json = raw_json.decode("utf-8")
        return Quote.model_validate_json(raw_json)

    async def publish_quote(self, quote: Quote) -> None:
        """Publish a normalized quote event onto the Redis stream."""
        payload = self.serialize_quote(quote)
        await self._client.xadd(
            name=self._stream,
            fields={"quote": payload},
            maxlen=self._maxlen,
            approximate=True,
        )

    async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
        """Yield Quote events asynchronously from the Redis stream using XREAD."""
        last_id = start_id
        while True:
            entries = await self._client.xread(
                streams={self._stream: last_id},
                count=100,
                block=self._block_ms,
            )
            if not entries:
                continue

            for _stream_name, messages in entries:
                for message_id, fields in messages:
                    last_id = (
                        message_id.decode("utf-8")
                        if isinstance(message_id, bytes)
                        else message_id
                    )
                    raw_quote = fields.get("quote") or fields.get(b"quote")
                    if raw_quote is None:
                        logger.warning(
                            "Skipping Redis stream entry {} missing 'quote' field",
                            last_id,
                        )
                        continue
                    yield self.deserialize_quote(raw_quote)

    async def close(self) -> None:
        """Close the underlying Redis client connection."""
        await self._client.aclose()
