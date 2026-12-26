"""Modèle ORM de configuration persistante du connecteur ``melodi_websocket``."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from core.orm.model import BaseModel, Boolean, DateTime, Integer, Mapped, String, Text, mapped_column
from modules.melodi_websocket.config import WebSocketDefaults, WebSocketTables


def _utcnow() -> datetime:
    """Retourne l'horodatage UTC naïf pour les colonnes PostgreSQL TIMESTAMP."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class MelodiWebSocketConfigModel(BaseModel):
    """Configuration persistante de connexion vers ``melodi_websocket_server``."""

    __tablename__ = WebSocketTables.CONFIG

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default="default")
    internal_url: Mapped[str] = mapped_column(
        String(255), default=WebSocketDefaults.INTERNAL_URL, nullable=False
    )
    public_ws_url: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    secret: Mapped[str] = mapped_column(Text, default="", nullable=False)
    timeout_seconds: Mapped[int] = mapped_column(
        Integer, default=WebSocketDefaults.TIMEOUT_SECONDS, nullable=False
    )
    grace_period_seconds: Mapped[int] = mapped_column(
        Integer, default=WebSocketDefaults.GRACE_PERIOD_SECONDS, nullable=False
    )
    verify_ssl: Mapped[bool] = mapped_column(
        Boolean, default=WebSocketDefaults.VERIFY_SSL, nullable=False
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, default=WebSocketDefaults.ENABLED, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=_utcnow, onupdate=_utcnow, nullable=False
    )

    def to_safe_dict(self) -> dict[str, Any]:
        """Retourne la configuration sans jamais exposer le secret en clair."""
        return {
            "id": self.id,
            "internal_url": self.internal_url,
            "public_ws_url": self.public_ws_url or "",
            "has_secret": bool(self.secret),
            "timeout_seconds": int(self.timeout_seconds or WebSocketDefaults.TIMEOUT_SECONDS),
            "grace_period_seconds": int(
                self.grace_period_seconds or WebSocketDefaults.GRACE_PERIOD_SECONDS
            ),
            "verify_ssl": bool(self.verify_ssl),
            "enabled": bool(self.enabled),
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }
