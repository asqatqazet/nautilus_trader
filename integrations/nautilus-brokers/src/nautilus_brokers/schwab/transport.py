"""One async OAuth session shared by the Schwab data and execution clients."""
import asyncio
import os
from pathlib import Path
from weakref import WeakValueDictionary


def required_env(name):
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"Set {name} before connecting to Schwab")
    return value


class SchwabHTTPError(RuntimeError):
    def __init__(self, operation, status):
        super().__init__(f"Schwab {operation} returned HTTP {status}")
        self.status = status

    @property
    def definite_rejection(self):
        return 400 <= self.status < 500 and self.status not in (408, 409, 425)


class SchwabSession:
    def __init__(self):
        self._client = None
        self._users = 0
        self._lock = asyncio.Lock()

    def acquire(self):
        if self._client is None:
            from schwab.auth import client_from_token_file

            self._client = client_from_token_file(
                str(Path(required_env("SCHWAB_TOKEN_PATH")).expanduser()),
                required_env("SCHWAB_APP_KEY"),
                required_env("SCHWAB_APP_SECRET"),
                asyncio=True,
            )
        self._users += 1

    async def release(self):
        self._users -= 1
        async with self._lock:
            if self._users == 0 and self._client is not None:
                sdk, self._client = self._client, None
                await sdk.close_async_session()

    async def call(self, operation, *args, **kwargs):
        # Serialize requests so data and execution cannot refresh one token concurrently.
        async with self._lock:
            response = await getattr(self._client, operation)(*args, **kwargs)
        if not 200 <= response.status_code < 300:
            raise SchwabHTTPError(operation, response.status_code)
        return response

    async def quotes(self, symbols):
        return (await self.call("get_quotes", tuple(symbols))).json()

    async def account(self, account_hash):
        from schwab.client import Client

        resp = await self.call("get_account", account_hash, fields=Client.Account.Fields.POSITIONS)
        return resp.json()["securitiesAccount"]

    async def submit(self, account_hash, payload):
        from schwab.utils import Utils

        resp = await self.call("place_order", account_hash, payload)
        order_id = Utils(self._client, account_hash).extract_order_id(resp)
        if order_id is None:
            raise RuntimeError("Schwab accepted submission without a readable order location")
        return str(order_id)


_sessions = WeakValueDictionary()


def shared_session(loop):
    session = _sessions.get(loop)
    if session is None:
        session = _sessions[loop] = SchwabSession()
    return session
