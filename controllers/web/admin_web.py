"""Contrôleur Web SPA pour l'administration de ``melodi_websocket`` (``/admin/melodi_websocket``)."""
from __future__ import annotations

from core.page_builder import Component, Page
from core.routing import Request, Response, require_permission
from core.utils import _url
from base.components import admin_layout
from modules.melodi_websocket.config import MODULE_NAME


class WebSocketAdminWebController:
    """Sert la page SPA d'administration et de supervision WebSocket."""

    @staticmethod
    @require_permission("melodi_websocket.config:read")
    async def index(request: Request, response: Response):
        """GET /admin/melodi_websocket"""
        content = Component(module_name=MODULE_NAME, name="config_shell")
        content.add_template("spa/config_shell.html")
        content.require_css(
            _url("static", {"module": MODULE_NAME, "path": ["spa", "config", "app.css"]}),
            priority=25,
        )
        content.require_js(
            _url("static", {"module": MODULE_NAME, "path": ["spa", "config", "app.js"]}),
            priority=25,
            type="module",
        )
        page = Page("Melodi WebSocket Server", admin_layout(content))
        return await response.render_page(page)
