"""Migration initiale idempotente pour la table de configuration ``melodi_websocket``."""
from __future__ import annotations

from sqlalchemy import text

from modules.melodi_websocket.config import WebSocketTables


async def migrate(options: dict) -> bool:
    """Crée la table de configuration PostgreSQL si elle n'existe pas encore.

    Args:
        options: Dictionnaire fourni par le moteur de migration Core contenant ``migration``.

    Returns:
        ``True`` si la migration a été exécutée, ``False`` si aucune session active n'est disponible.
    """
    migration = options.get("migration")
    session = getattr(migration, "current_session", None)
    if session is None:
        return False

    table_name = WebSocketTables.CONFIG
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        id VARCHAR(32) PRIMARY KEY DEFAULT 'default',
        internal_url VARCHAR(255) NOT NULL DEFAULT 'http://127.0.0.1:8070',
        public_ws_url VARCHAR(255),
        secret TEXT NOT NULL DEFAULT '',
        timeout_seconds INTEGER NOT NULL DEFAULT 5,
        grace_period_seconds INTEGER NOT NULL DEFAULT 180,
        verify_ssl BOOLEAN NOT NULL DEFAULT TRUE,
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at TIMESTAMP NOT NULL DEFAULT NOW()
    )
    """
    await session.execute(text(ddl))
    return True
