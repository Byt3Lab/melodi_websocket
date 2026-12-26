"""Constantes, tables SQL préfixées et valeurs par défaut du module ``melodi_websocket``."""
from __future__ import annotations

from core import get_prefix_table
from core.db.base_module_tables import BaseModuleTables

MODULE_NAME = "melodi_websocket"
PREFIX_TABLE = get_prefix_table(MODULE_NAME)
ASSET_HANDLE_CLIENT = "melodi-websocket-client"
ASSET_HANDLE_DASHBOARD_WIDGET_CSS = "melodi-websocket-dashboard-widget-css"
ASSET_HANDLE_DASHBOARD_WIDGET_JS = "melodi-websocket-dashboard-widget-js"
DASHBOARD_WIDGET_ROUTES = ("/admin", "/admin/", "/admin/base", "/admin/base/")


class WebSocketTables(BaseModuleTables):
    """Tables SQL préfixées du module ``melodi_websocket``."""

    CONFIG = f"{PREFIX_TABLE}config"


class WebSocketDefaults:
    """Valeurs par défaut de connexion vers ``melodi_websocket_server``."""

    INTERNAL_URL = "http://127.0.0.1:8070"
    PUBLIC_WS_URL = ""
    TIMEOUT_SECONDS = 5
    GRACE_PERIOD_SECONDS = 180
    VERIFY_SSL = True
    ENABLED = True
