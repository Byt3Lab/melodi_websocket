"""Point d'entrée du module d'infrastructure ``melodi_websocket``."""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import jinja2

from core.module import ApplicationModule, Permission
from core.utils import _url
from modules.melodi_websocket.config import (
    ASSET_HANDLE_CLIENT,
    ASSET_HANDLE_DASHBOARD_WIDGET_CSS,
    ASSET_HANDLE_DASHBOARD_WIDGET_JS,
    DASHBOARD_WIDGET_ROUTES,
    MODULE_NAME,
)
from modules.melodi_websocket.controllers import (
    WebSocketAPIController,
    WebSocketAdminWebController,
)
from modules.melodi_websocket.models import MelodiWebSocketConfigModel
from modules.melodi_websocket.services import (
    WebSocketClientService,
    WebSocketConfigService,
)
from modules.melodi_websocket.tasks import register_websocket_tasks

logger = logging.getLogger("melodi_websocket.module")


class MelodiWebSocketModule(ApplicationModule):
    """Module officiel MELODI ERP connectant l'ERP à ``melodi_websocket_server``.

    Expose :
        - La façade ``app.websocket_service`` pour les modules Python.
        - Les Action Hooks ``melodi_websocket.*`` pour un découplage strict inter-modules.
        - Le client frontend ``websocket_manager.js`` enregistré dans ``GlobalAssetRegistry``.
        - L'API REST ``/api/melodi_websocket/*`` et la SPA ``/admin/melodi_websocket``.
    """

    def __init__(self) -> None:
        super().__init__(name=MODULE_NAME, router_name=MODULE_NAME)
        self.config_service: WebSocketConfigService | None = None
        self.ws_client: WebSocketClientService | None = None

    def _get_permissions(self) -> list[Permission]:
        return [
            Permission(
                self,
                "config:read",
                description="Consulter la configuration Melodi WebSocket Server",
                title_key="mws.perm_config_read_title",
                description_key="mws.perm_config_read_desc",
            ),
            Permission(
                self,
                "config:write",
                description="Modifier, tester et administrer Melodi WebSocket Server",
                title_key="mws.perm_config_write_title",
                description_key="mws.perm_config_write_desc",
            ),
            Permission(
                self,
                "monitor:read",
                description="Superviser les clients, canaux et sessions WebSocket actifs",
                title_key="mws.perm_monitor_read_title",
                description_key="mws.perm_monitor_read_desc",
            ),
            Permission(
                self,
                "broadcast:write",
                description="Diffuser des événements temps réel via Melodi WebSocket Server",
                title_key="mws.perm_broadcast_write_title",
                description_key="mws.perm_broadcast_write_desc",
            ),
        ]

    async def run_dev_migrations(self) -> None:
        """Synchronise le schéma de développement en mode debug."""
        if getattr(self.app, "db", None):
            await self.app.db.create_all([MelodiWebSocketConfigModel])

    def _register_routes(self) -> None:
        for router in (self.api_router, self.api_admin_router):
            router.add_route("/client-config", WebSocketAPIController.client_config, methods=["GET"])
            router.add_route("/config", WebSocketAPIController.get_config, methods=["GET"])
            router.add_route("/config", WebSocketAPIController.save_config, methods=["POST"])
            router.add_route("/test-connection", WebSocketAPIController.test_connection, methods=["POST"])
            router.add_route("/status", WebSocketAPIController.get_status, methods=["GET"])
            router.add_route("/clients", WebSocketAPIController.list_clients, methods=["GET"])
            router.add_route("/channels", WebSocketAPIController.list_channels, methods=["GET"])
            router.add_route("/sessions", WebSocketAPIController.list_sessions, methods=["GET"])
            router.add_route("/clients/disconnect", WebSocketAPIController.disconnect_client, methods=["POST"])
            router.add_route("/broadcast", WebSocketAPIController.broadcast, methods=["POST"])
            router.add_route("/server/restart", WebSocketAPIController.restart_server, methods=["POST"])

        self.admin_router.add_route("", WebSocketAdminWebController.index, methods=["GET"])
        self.admin_router.add_route("/", WebSocketAdminWebController.index, methods=["GET"])

    def _register_actions(self) -> None:
        self.add_action("publish", self.action_publish)
        self.add_action("broadcast", self.action_broadcast)
        self.add_action("emit", self.action_broadcast)
        self.add_action("emit_to_user", self.action_emit_to_user)
        self.add_action("emit_to_channel", self.action_emit_to_channel)
        self.add_action("get_presence", self.action_get_presence)
        self.add_action("get_stats", self.action_get_stats)
        self.add_action("get_health", self.action_get_health)
        self.add_action("is_available", self.action_is_available)
        self.add_action("disconnect_client", self.action_disconnect_client)
        self.add_action("disconnect_user", self.action_disconnect_user)

    def _register_assets(self) -> None:
        self.enqueue_script(
            ASSET_HANDLE_CLIENT,
            _url("static", {"module": MODULE_NAME, "path": ["ts", "websocket_manager.js"]}),
            scope="admin",
            priority=15,
            defer=True,
            location="body",
        )
        self.enqueue_style(
            ASSET_HANDLE_DASHBOARD_WIDGET_CSS,
            _url("static", {"module": MODULE_NAME, "path": ["widgets", "dashboard_widget.css"]}),
            scope="admin",
            routes=DASHBOARD_WIDGET_ROUTES,
            priority=30,
        )
        self.enqueue_script(
            ASSET_HANDLE_DASHBOARD_WIDGET_JS,
            _url("static", {"module": MODULE_NAME, "path": ["widgets", "dashboard_widget.js"]}),
            scope="admin",
            routes=DASHBOARD_WIDGET_ROUTES,
            deps=[ASSET_HANDLE_CLIENT],
            priority=30,
            defer=True,
            location="body",
        )

    def render_widget_template(self, template_name: str, **context: Any):
        """Résout et rend un template Jinja2 situé dans ``modules/melodi_websocket/widgets/``."""
        template_path = Path(__file__).resolve().parent / "widgets" / f"{template_name}.html"
        if not template_path.is_file():
            return super().render_widget_template(template_name, **context)

        template_str = template_path.read_text(encoding="utf-8")

        def _render(**kwargs: Any) -> str:
            ctx = {"t": self.t, "_": self.t, "_url": _url, **context, **kwargs}
            if ctx.get("stats") is None:
                ctx["stats"] = {}
            return jinja2.Template(template_str).render(**ctx)

        return _render

    def _register_dashboard_widget(self) -> None:
        """Enregistre le widget d'état WebSocket sur le tableau de bord principal."""

        def _render_widget(**kwargs: Any) -> str:
            client_cfg = self.ws_client.get_client_config() if self.ws_client else {}
            renderer = self.render_widget_template(
                "dashboard_widget",
                ws_enabled=bool(client_cfg.get("available")),
                ws_url=str(client_cfg.get("ws_url") or ""),
            )
            return renderer(**kwargs) if callable(renderer) else ""

        self.register_dashboard_widget(
            title="Connexion WebSocket",
            component=_render_widget,
            dimensions={"w": 2, "h": 2},
            priority=80,
            required_permission=f"{MODULE_NAME}.config:read",
        )

    def _register_navigation(self) -> None:
        self.register_navigation(
            label="WebSocket",
            icon="name=lan&fill=white",
            url=f"/admin/{MODULE_NAME}/",
            priority=85,
            required_permission=f"{MODULE_NAME}.config:read",
        )

    async def load(self) -> None:
        """Initialise la configuration, le client WS, les routes, hooks, widget et assets."""
        self.permissions = self._get_permissions()
        self.config_service = WebSocketConfigService(self)
        self.ws_client = WebSocketClientService(self.app)
        register_websocket_tasks(self)

        if getattr(getattr(self.app, "server", None), "app", None) and self.app.server.app.debug:
            await self.run_dev_migrations()
        else:
            try:
                await self.config_service.ensure_schema()
            except Exception as exc:
                logger.warning("ensure_schema melodi_websocket: %s", exc)

        await self.config_service.apply_to_client()
        self._register_routes()
        self._register_actions()
        self._register_assets()
        self._register_dashboard_widget()
        self._register_navigation()

    def stop(self) -> None:
        """Détache proprement la façade WebSocket et désactive les assets frontend."""
        self.dequeue_asset(ASSET_HANDLE_CLIENT)
        self.dequeue_asset(ASSET_HANDLE_DASHBOARD_WIDGET_CSS)
        self.dequeue_asset(ASSET_HANDLE_DASHBOARD_WIDGET_JS)
        if self.app is not None and getattr(self.app, "websocket_service", None) is self.ws_client:
            self.app.websocket_service = None

    # --- Action Hooks inter-modules ---

    async def action_publish(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Action ``melodi_websocket.publish`` : publie un message sur un canal."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        channel = str(payload.get("channel") or "")
        message = payload.get("message") if isinstance(payload.get("message"), dict) else {}
        user_ids = payload.get("user_ids") if isinstance(payload.get("user_ids"), list) else None
        return await self.ws_client.publish(channel, message, user_ids=user_ids)

    async def action_broadcast(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Action ``melodi_websocket.broadcast`` / ``emit`` : diffuse un événement."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        event = str(payload.get("event") or "").strip()
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        channels = payload.get("channels") if isinstance(payload.get("channels"), list) else None
        user_ids = payload.get("user_ids") if isinstance(payload.get("user_ids"), list) else None
        return await self.ws_client.broadcast(event, data, channels=channels, user_ids=user_ids)

    async def action_emit_to_user(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Action ``melodi_websocket.emit_to_user`` : cible un ou plusieurs utilisateurs."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        target = payload.get("user_ids") or payload.get("user_id")
        if not target:
            return {"success": False, "error": "Champ 'user_id' ou 'user_ids' requis."}
        event = str(payload.get("event") or "").strip()
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        return await self.ws_client.emit_to_user(target, event, data)

    async def action_emit_to_channel(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Action ``melodi_websocket.emit_to_channel`` : cible un ou plusieurs canaux."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        target = payload.get("channels") or payload.get("channel")
        if not target:
            return {"success": False, "error": "Champ 'channel' ou 'channels' requis."}
        event = str(payload.get("event") or "").strip()
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        return await self.ws_client.emit_to_channel(target, event, data)

    async def action_get_presence(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Action ``melodi_websocket.get_presence``."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        return await self.ws_client.get_presence()

    async def action_get_stats(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Action ``melodi_websocket.get_stats``."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        return await self.ws_client.get_stats()

    async def action_get_health(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Action ``melodi_websocket.get_health``."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        return await self.ws_client.get_health()

    async def action_is_available(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Action ``melodi_websocket.is_available``."""
        if not self.ws_client:
            return {"available": False, "ws_url": "", "grace_period_seconds": 0}
        return self.ws_client.get_client_config()

    async def action_disconnect_client(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Action ``melodi_websocket.disconnect_client``."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        client_id = str(payload.get("client_id") or "").strip()
        if not client_id:
            return {"success": False, "error": "Champ 'client_id' requis."}
        return await self.ws_client.disconnect_client(client_id, str(payload.get("reason") or ""))

    async def action_disconnect_user(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Action ``melodi_websocket.disconnect_user``."""
        if not self.ws_client:
            return {"success": False, "error": "WebSocketClientService non initialisé."}
        user_id = str(payload.get("user_id") or "").strip()
        if not user_id:
            return {"success": False, "error": "Champ 'user_id' requis."}
        return await self.ws_client.disconnect_user(user_id, str(payload.get("reason") or ""))


module = MelodiWebSocketModule()
