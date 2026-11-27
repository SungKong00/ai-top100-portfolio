"""Composition root: register business dependencies here, outside channel code."""
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx

from .durable import DurableService
from .store import Store
from .workflows.practice import configure_practice


def configure_service(store: Store, client: httpx.AsyncClient) -> DurableService:
    """Select the workflow and its dependencies.

    Model/API adapters can share client. Practice needs no external services.
    """
    return configure_practice(store)


@dataclass(frozen=True)
class Application:
    service: DurableService
    store: Store
    client: httpx.AsyncClient


@asynccontextmanager
async def open_application(state_path: str, *,
        configure: Callable[[Store, httpx.AsyncClient], DurableService] | None = None,
        transport: httpx.AsyncBaseTransport | None = None) -> AsyncIterator[Application]:
    """Own process resources; close them even if configuration or execution fails."""
    async with Store(state_path) as store:
        if transport is None:
            transport = httpx.AsyncHTTPTransport(local_address='0.0.0.0', retries=0)
        async with httpx.AsyncClient(transport=transport, trust_env=False) as client:
            service = (configure or configure_service)(store, client)
            try:
                await service.start()
                yield Application(service, store, client)
            finally:
                await service.close()
