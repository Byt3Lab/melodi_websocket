"""Tâches asynchrones ``TaskManager`` du module ``melodi_websocket``."""
from __future__ import annotations

from typing import Any

from core.tasks.registry import TaskRegistry
from modules.melodi_websocket.config import MODULE_NAME


def register_websocket_tasks(module: Any) -> None:
    """Enregistre la tâche asynchrone de diffusion batch dans ``TaskRegistry``.

    Args:
        module: Instance ``MelodiWebSocketModule`` portant ``ws_client``.
    """

    async def broadcast_async(
        event: str,
        data: dict[str, Any] | None = None,
        channels: list[str] | None = None,
        user_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        """Diffuse un événement temps réel hors de la requête HTTP via ``TaskManager``."""
        client = getattr(module, "ws_client", None)
        if client is None:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        return await client.broadcast(event, data or {}, channels=channels, user_ids=user_ids)

    TaskRegistry.get_instance().register(
        f"{MODULE_NAME}.broadcast_async",
        broadcast_async,
        module=MODULE_NAME,
    )
