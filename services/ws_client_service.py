"""Client HTTP asynchrone et façade publique vers ``melodi_websocket_server``.

Responsabilité unique :
    Fournir aux modules MELODI ERP une interface unifiée, asynchrone et découplée
    pour diffuser des événements temps réel, consulter la présence, superviser les
    clients/canaux/sessions et administrer ``melodi_websocket_server``.
"""
from __future__ import annotations

import logging
import time
from typing import Any
from urllib.parse import urlparse

import httpx

from modules.melodi_websocket.config import MODULE_NAME, WebSocketDefaults

logger = logging.getLogger("melodi_websocket.client")


def _derive_public_ws_url(internal_url: str, public_ws_url: str) -> str:
    """Calcule l'URL WebSocket navigateur depuis ``public_ws_url`` ou ``internal_url``."""
    if public_ws_url:
        cleaned = public_ws_url.rstrip("/")
        return cleaned if cleaned.endswith("/ws") else f"{cleaned}/ws"
    parsed = urlparse(internal_url)
    scheme = "wss" if parsed.scheme == "https" else "ws"
    netloc = parsed.netloc or "127.0.0.1:8070"
    return f"{scheme}://{netloc}/ws"


class WebSocketClientService:
    """Client asynchrone et façade officielle ``app.websocket_service``."""

    def __init__(self, app: Any = None, config: dict[str, Any] | None = None) -> None:
        self.app = app
        self._internal_url: str = WebSocketDefaults.INTERNAL_URL
        self._public_ws_url: str = WebSocketDefaults.PUBLIC_WS_URL
        self._secret: str = ""
        self._timeout_seconds: int = WebSocketDefaults.TIMEOUT_SECONDS
        self._grace_period_seconds: int = WebSocketDefaults.GRACE_PERIOD_SECONDS
        self._verify_ssl: bool = WebSocketDefaults.VERIFY_SSL
        self._enabled: bool = WebSocketDefaults.ENABLED
        self._client: httpx.AsyncClient | None = None
        if config:
            self.update_config(config)

    def update_config(self, config: dict[str, Any]) -> None:
        """Met à jour la configuration active en mémoire et réinitialise le pool HTTP."""
        self._internal_url = str(config.get("internal_url") or WebSocketDefaults.INTERNAL_URL).rstrip("/")
        self._public_ws_url = str(config.get("public_ws_url") or "").strip().rstrip("/")
        self._secret = str(config.get("secret") or "")
        self._timeout_seconds = max(1, min(60, int(config.get("timeout_seconds") or WebSocketDefaults.TIMEOUT_SECONDS)))
        self._grace_period_seconds = max(
            0, int(config.get("grace_period_seconds") or WebSocketDefaults.GRACE_PERIOD_SECONDS)
        )
        self._verify_ssl = bool(config.get("verify_ssl", True))
        self._enabled = bool(config.get("enabled", True))
        self._client = None

    def is_available(self) -> bool:
        """Indique si le connecteur est activé et configuré avec une URL interne."""
        return bool(self._enabled and self._internal_url)

    def get_client_config(self) -> dict[str, Any]:
        """Retourne la configuration publique consommée par le client navigateur (zéro secret)."""
        return {
            "available": self.is_available(),
            "ws_url": _derive_public_ws_url(self._internal_url, self._public_ws_url) if self.is_available() else "",
            "grace_period_seconds": self._grace_period_seconds,
        }

    def _get_http_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                base_url=self._internal_url,
                timeout=float(self._timeout_seconds),
                verify=self._verify_ssl,
            )
        return self._client

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self._secret:
            headers["X-Internal-Secret"] = self._secret
        return headers

    async def _capture_error(self, exc: Exception, error_code: str) -> None:
        """Remonte une erreur technique au bug tracker universel sans PII."""
        tracker = getattr(self.app, "error_tracker", None)
        if tracker is not None:
            try:
                await tracker.capture_exception(exc, module=MODULE_NAME, error_code=error_code)
            except Exception:
                pass

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
        error_code: str = "melodi_websocket.client.request_failed",
    ) -> dict[str, Any]:
        """Exécute un appel HTTP interne authentifié vers ``melodi_websocket_server``."""
        if not self.is_available():
            return {"success": False, "error": "Le service WebSocket est désactivé ou non configuré."}
        try:
            client = self._get_http_client()
            resp = await client.request(
                method,
                path,
                headers=self._headers(),
                json=json_body,
                params=params,
            )
            payload = resp.json() if resp.content else {}
            if resp.status_code >= 400:
                msg = payload.get("message") if isinstance(payload, dict) else f"HTTP {resp.status_code}"
                return {"success": False, "status_code": resp.status_code, "error": msg}
            return {"success": True, "data": payload}
        except Exception as exc:
            logger.warning("Erreur appel WebSocket %s %s: %s", method, path, exc)
            await self._capture_error(exc, error_code)
            return {"success": False, "error": str(exc)}

    async def broadcast(
        self,
        event: str,
        data: dict[str, Any] | None = None,
        *,
        channels: list[str] | None = None,
        user_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        """Diffuse un événement temps réel à des canaux, utilisateurs ou à tous les clients.

        Args:
            event: Nom de l'événement (ex. ``notification:new``, ``order:updated``).
            data: Charge utile JSON-sérialisable associée à l'événement.
            channels: Liste optionnelle de canaux cibles.
            user_ids: Liste optionnelle d'identifiants utilisateurs cibles.

        Returns:
            Dictionnaire ``{"success": bool, "data" | "error": ...}``.
        """
        if not event or not str(event).strip():
            return {"success": False, "error": "Le champ 'event' est requis."}
        body: dict[str, Any] = {"event": str(event).strip(), "data": data or {}}
        if channels:
            body["channels"] = [str(c) for c in channels if c]
        if user_ids:
            body["user_ids"] = [str(u) for u in user_ids if u]
        return await self._request(
            "POST",
            "/internal/broadcast",
            json_body=body,
            error_code="melodi_websocket.client.broadcast_failed",
        )

    async def publish(
        self,
        channel: str,
        message: dict[str, Any],
        *,
        user_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        """Publie un message structuré sur un canal (contrat compatible ``melodi_notifications``)."""
        event_name = str(message.get("event") or message.get("type") or "message")
        event_data = message.get("data") if isinstance(message.get("data"), dict) else message
        channels = [channel] if channel else None
        return await self.broadcast(event_name, event_data, channels=channels, user_ids=user_ids)

    async def emit_to_user(
        self,
        user_id: str | list[str],
        event: str,
        data: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Envoie un événement temps réel à un ou plusieurs utilisateurs."""
        uids = [user_id] if isinstance(user_id, str) else list(user_id)
        return await self.broadcast(event, data, user_ids=uids)

    async def emit_to_channel(
        self,
        channel: str | list[str],
        event: str,
        data: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Envoie un événement temps réel à un ou plusieurs canaux."""
        chans = [channel] if isinstance(channel, str) else list(channel)
        return await self.broadcast(event, data, channels=chans)

    async def get_health(self) -> dict[str, Any]:
        """Vérifie l'état de santé de ``melodi_websocket_server`` avec latence mesurée."""
        started = time.perf_counter()
        res = await self._request("GET", "/internal/health", error_code="melodi_websocket.client.health_failed")
        res["latency_ms"] = round((time.perf_counter() - started) * 1000, 2)
        return res

    async def get_stats(self) -> dict[str, Any]:
        """Récupère les métriques détaillées du serveur WebSocket."""
        return await self._request("GET", "/internal/stats", error_code="melodi_websocket.client.stats_failed")

    async def get_presence(self) -> dict[str, Any]:
        """Récupère les utilisateurs en ligne et sessions en période de grâce."""
        return await self._request("GET", "/internal/presence", error_code="melodi_websocket.client.presence_failed")

    async def get_clients(self, channel: str = "", user_id: str = "") -> dict[str, Any]:
        """Liste les clients WebSocket actifs avec filtres optionnels."""
        params: dict[str, str] = {}
        if channel:
            params["channel"] = channel
        if user_id:
            params["user_id"] = user_id
        return await self._request(
            "GET", "/internal/admin/clients", params=params or None, error_code="melodi_websocket.client.clients_failed"
        )

    async def get_channels(self) -> dict[str, Any]:
        """Liste les canaux actifs et leur nombre d'abonnés."""
        return await self._request(
            "GET", "/internal/admin/channels", error_code="melodi_websocket.client.channels_failed"
        )

    async def get_sessions(self) -> dict[str, Any]:
        """Liste les sessions WebSocket actives et en période de grâce."""
        return await self._request("GET", "/internal/sessions", error_code="melodi_websocket.client.sessions_failed")

    async def disconnect_client(self, client_id: str, reason: str = "") -> dict[str, Any]:
        """Déconnecte de force un client par son ``client_id``."""
        return await self._request(
            "POST",
            "/internal/admin/clients/disconnect",
            json_body={"client_id": client_id, "reason": reason},
            error_code="melodi_websocket.client.disconnect_failed",
        )

    async def disconnect_user(self, user_id: str, reason: str = "") -> dict[str, Any]:
        """Déconnecte toutes les connexions WebSocket d'un utilisateur."""
        return await self._request(
            "POST",
            "/internal/admin/clients/disconnect",
            json_body={"user_id": user_id, "reason": reason},
            error_code="melodi_websocket.client.disconnect_failed",
        )

    async def clear_grace_sessions(self) -> dict[str, Any]:
        """Purge toutes les sessions en attente de reconnexion (période de grâce)."""
        return await self._request(
            "POST",
            "/internal/admin/sessions/clear-grace",
            error_code="melodi_websocket.client.clear_grace_failed",
        )

    async def restart_server(self) -> dict[str, Any]:
        """Déclenche un arrêt/redémarrage gracieux de ``melodi_websocket_server``."""
        return await self._request(
            "POST", "/internal/admin/restart", error_code="melodi_websocket.client.restart_failed"
        )

    async def test_connection(self) -> dict[str, Any]:
        """Teste la connectivité et l'authentification vers ``melodi_websocket_server``."""
        health = await self.get_health()
        if not health.get("success"):
            return {
                "success": False,
                "latency_ms": health.get("latency_ms", 0),
                "message": health.get("error") or "Impossible de joindre Melodi WebSocket Server.",
            }

        stats = await self.get_stats()
        if not stats.get("success"):
            return {
                "success": False,
                "latency_ms": health.get("latency_ms", 0),
                "message": stats.get("error") or "Serveur joignable mais secret interne refusé.",
            }

        health_data = health.get("data") or {}
        return {
            "success": True,
            "latency_ms": health.get("latency_ms", 0),
            "node_id": health_data.get("node_id"),
            "scale_mode": health_data.get("scale_mode"),
            "redis_status": health_data.get("redis_status"),
            "active_connections": health_data.get("active_connections", 0),
            "message": f"Connexion établie ({health.get('latency_ms', 0)} ms).",
        }

    async def aclose(self) -> None:
        """Ferme proprement le pool HTTP asynchrone."""
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
        self._client = None
