"""Service de persistance et synchronisation live de la configuration ``melodi_websocket``."""
from __future__ import annotations

import logging
from typing import Any
from urllib.parse import urlparse

from sqlalchemy import select

from modules.melodi_websocket.config import WebSocketDefaults
from modules.melodi_websocket.models.config_model import MelodiWebSocketConfigModel
from .secret_cipher import decrypt_secret, encrypt_secret
from .ws_client_service import WebSocketClientService

logger = logging.getLogger("melodi_websocket.config")


def _validate_http_url(url: str, field_label: str) -> str:
    """Valide une URL HTTP/HTTPS pour éviter les schémas invalides."""
    cleaned = url.strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"{field_label} doit être une URL http:// ou https:// valide.")
    return cleaned


def _validate_ws_url(url: str) -> str:
    """Valide une URL WebSocket publique optionnelle (``ws://`` ou ``wss://``)."""
    cleaned = url.strip().rstrip("/")
    if not cleaned:
        return ""
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("ws", "wss") or not parsed.netloc:
        raise ValueError("L'URL WebSocket publique doit commencer par ws:// ou wss://.")
    return cleaned


class WebSocketConfigService:
    """Gère la lecture, la sauvegarde chiffrée et le rechargement du client WebSocket."""

    def __init__(self, module: Any) -> None:
        self.module = module
        self.app = getattr(module, "app", None)

    async def ensure_schema(self) -> None:
        """Garantit l'existence de la table de configuration."""
        if not self.app or not getattr(self.app, "db", None):
            return
        await self.app.db.create_all([MelodiWebSocketConfigModel])

    def _default_raw(self) -> dict[str, Any]:
        return {
            "internal_url": WebSocketDefaults.INTERNAL_URL,
            "public_ws_url": WebSocketDefaults.PUBLIC_WS_URL,
            "secret": "",
            "timeout_seconds": WebSocketDefaults.TIMEOUT_SECONDS,
            "grace_period_seconds": WebSocketDefaults.GRACE_PERIOD_SECONDS,
            "verify_ssl": WebSocketDefaults.VERIFY_SSL,
            "enabled": WebSocketDefaults.ENABLED,
        }

    async def get_raw_config(self) -> dict[str, Any]:
        """Lit la configuration active depuis PostgreSQL (via session lecture)."""
        defaults = self._default_raw()
        if not self.app or not getattr(self.app, "db", None):
            return defaults
        try:
            async with self.app.db.get_read_session() as session:
                row = (
                    await session.execute(
                        select(MelodiWebSocketConfigModel).where(MelodiWebSocketConfigModel.id == "default")
                    )
                ).scalar_one_or_none()
                if row is None:
                    return defaults
                plain_secret = self._safe_decrypt(row.secret or "")
                return {
                    "internal_url": row.internal_url,
                    "public_ws_url": row.public_ws_url or "",
                    "secret": plain_secret,
                    "timeout_seconds": int(row.timeout_seconds or WebSocketDefaults.TIMEOUT_SECONDS),
                    "grace_period_seconds": int(
                        row.grace_period_seconds or WebSocketDefaults.GRACE_PERIOD_SECONDS
                    ),
                    "verify_ssl": bool(row.verify_ssl),
                    "enabled": bool(row.enabled),
                }
        except Exception as exc:
            logger.warning("Lecture configuration melodi_websocket impossible: %s", exc)
            return defaults

    def _safe_decrypt(self, stored: str) -> str:
        if not stored:
            return ""
        try:
            return decrypt_secret(stored, self.app)
        except ValueError as exc:
            logger.warning("Déchiffrement secret melodi_websocket impossible: %s", exc)
            return ""

    async def get_safe_config(self) -> dict[str, Any]:
        """Retourne la configuration sans jamais exposer le secret en clair."""
        raw = await self.get_raw_config()
        return {
            **{k: v for k, v in raw.items() if k != "secret"},
            "has_secret": bool(raw.get("secret")),
        }

    async def save_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Valide, chiffre le secret, persiste en base et synchronise le client en mémoire."""
        await self.ensure_schema()
        internal_url = _validate_http_url(
            str(payload.get("internal_url") or WebSocketDefaults.INTERNAL_URL),
            "L'URL interne WebSocket",
        )
        public_ws_url = _validate_ws_url(str(payload.get("public_ws_url") or ""))
        new_secret = str(payload.get("secret") or "").strip()
        timeout_seconds = max(1, min(60, int(payload.get("timeout_seconds") or WebSocketDefaults.TIMEOUT_SECONDS)))
        grace_period_seconds = max(
            0, min(3600, int(payload.get("grace_period_seconds") or WebSocketDefaults.GRACE_PERIOD_SECONDS))
        )
        verify_ssl = bool(payload.get("verify_ssl", True))
        enabled = bool(payload.get("enabled", True))

        async with self.app.db.get_session() as session:
            row = (
                await session.execute(
                    select(MelodiWebSocketConfigModel).where(MelodiWebSocketConfigModel.id == "default")
                )
            ).scalar_one_or_none()
            if row is None:
                row = MelodiWebSocketConfigModel(id="default")
                session.add(row)

            row.internal_url = internal_url
            row.public_ws_url = public_ws_url or None
            if new_secret:
                row.secret = encrypt_secret(new_secret, self.app)
            row.timeout_seconds = timeout_seconds
            row.grace_period_seconds = grace_period_seconds
            row.verify_ssl = verify_ssl
            row.enabled = enabled
            await session.commit()
            await session.refresh(row)

        await self.apply_to_client()
        return await self.get_safe_config()

    async def apply_to_client(self) -> WebSocketClientService:
        """Synchronise la configuration courante avec ``WebSocketClientService`` et ``app.websocket_service``."""
        raw = await self.get_raw_config()
        client: WebSocketClientService | None = getattr(self.module, "ws_client", None)
        if client is None:
            client = WebSocketClientService(self.app, raw)
            self.module.ws_client = client
        else:
            client.update_config(raw)

        if self.app is not None:
            self.app.websocket_service = client
        return client

    async def test_connection(self, override: dict[str, Any] | None = None) -> dict[str, Any]:
        """Teste la connexion vers ``melodi_websocket_server`` avec surcharge optionnelle."""
        raw = await self.get_raw_config()
        if override:
            if override.get("internal_url"):
                raw["internal_url"] = _validate_http_url(str(override["internal_url"]), "L'URL interne WebSocket")
            if override.get("secret"):
                raw["secret"] = str(override["secret"]).strip()
            if "verify_ssl" in override:
                raw["verify_ssl"] = bool(override["verify_ssl"])
            if override.get("timeout_seconds"):
                raw["timeout_seconds"] = max(1, min(60, int(override["timeout_seconds"])))
            raw["enabled"] = True

        temp_client = WebSocketClientService(self.app, raw)
        try:
            return await temp_client.test_connection()
        finally:
            await temp_client.aclose()
