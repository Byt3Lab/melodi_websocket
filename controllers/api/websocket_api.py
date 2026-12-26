"""Contrôleur API REST pour la configuration, la supervision et le broadcast WebSocket."""
from __future__ import annotations

from typing import Any

from core.routing import Request, Response
from core.routing.decorator import require_permission
from modules.melodi_websocket.config import MODULE_NAME
from modules.melodi_websocket.services.config_service import WebSocketConfigService
from modules.melodi_websocket.services.ws_client_service import WebSocketClientService


class WebSocketAPIController:
    """Expose l'API REST ``/api/melodi_websocket/*`` (validation et délégation aux services)."""

    @staticmethod
    def _get_module(request: Request) -> Any:
        return getattr(request, "module", None) or request.app.module_manager.modules.get(MODULE_NAME)

    @staticmethod
    def _get_config_service(request: Request) -> WebSocketConfigService:
        mod = WebSocketAPIController._get_module(request)
        if mod and getattr(mod, "config_service", None):
            return mod.config_service
        return WebSocketConfigService(mod)

    @staticmethod
    def _get_client(request: Request) -> WebSocketClientService:
        mod = WebSocketAPIController._get_module(request)
        if mod and getattr(mod, "ws_client", None):
            return mod.ws_client
        return WebSocketClientService(getattr(request, "app", None))

    @staticmethod
    async def _read_json(request: Request) -> dict[str, Any]:
        if hasattr(request, "get_json"):
            data = request.get_json()
            if hasattr(data, "__await__"):
                data = await data
            return data if isinstance(data, dict) else {}
        data = getattr(request, "json", None)
        return data if isinstance(data, dict) else {}

    @staticmethod
    def _get_query_param(request: Request, key: str, default: str = "") -> str:
        args = getattr(request, "args", None) or {}
        val = args.get(key, default)
        return str(val) if val is not None else default

    @staticmethod
    async def _capture_error(request: Request, exc: Exception, error_code: str) -> None:
        tracker = getattr(getattr(request, "app", None), "error_tracker", None)
        if tracker is not None:
            try:
                await tracker.capture_exception(exc, module=MODULE_NAME, error_code=error_code)
            except Exception:
                pass

    @staticmethod
    async def client_config(request: Request, response: Response):
        """GET /api/melodi_websocket/client-config — Configuration publique pour ``websocket_manager.ts``."""
        client = WebSocketAPIController._get_client(request)
        return response.send_json({"success": True, "data": client.get_client_config()})

    @staticmethod
    @require_permission("melodi_websocket.config:read")
    async def get_config(request: Request, response: Response):
        """GET /api/melodi_websocket/config"""
        try:
            svc = WebSocketAPIController._get_config_service(request)
            data = await svc.get_safe_config()
            return response.send_json({"success": True, "data": data})
        except Exception as exc:
            await WebSocketAPIController._capture_error(request, exc, f"{MODULE_NAME}.api.get_config_failed")
            return response.send_json({"success": False, "error": str(exc)}, status=500)

    @staticmethod
    @require_permission("melodi_websocket.config:write")
    async def save_config(request: Request, response: Response):
        """POST /api/melodi_websocket/config"""
        try:
            body = await WebSocketAPIController._read_json(request)
            svc = WebSocketAPIController._get_config_service(request)
            data = await svc.save_config(body)
            return response.send_json({
                "success": True,
                "message": "Configuration Melodi WebSocket Server enregistrée avec succès.",
                "data": data,
            })
        except ValueError as exc:
            return response.send_json({"success": False, "error": str(exc)}, status=400)
        except Exception as exc:
            await WebSocketAPIController._capture_error(request, exc, f"{MODULE_NAME}.api.save_config_failed")
            return response.send_json({"success": False, "error": str(exc)}, status=500)

    @staticmethod
    @require_permission("melodi_websocket.config:write")
    async def test_connection(request: Request, response: Response):
        """POST /api/melodi_websocket/test-connection"""
        try:
            body = await WebSocketAPIController._read_json(request)
            svc = WebSocketAPIController._get_config_service(request)
            res = await svc.test_connection(override=body)
            return response.send_json({
                "success": bool(res.get("success")),
                "data": res,
                "message": res.get("message"),
            })
        except ValueError as exc:
            return response.send_json({"success": False, "error": str(exc)}, status=400)
        except Exception as exc:
            await WebSocketAPIController._capture_error(request, exc, f"{MODULE_NAME}.api.test_connection_failed")
            return response.send_json({"success": False, "error": str(exc)}, status=500)

    @staticmethod
    @require_permission("melodi_websocket.config:read")
    async def get_status(request: Request, response: Response):
        """GET /api/melodi_websocket/status — Santé, statistiques et présence en direct."""
        client = WebSocketAPIController._get_client(request)
        health = await client.get_health()
        stats = await client.get_stats() if health.get("success") else {"success": False}
        presence = await client.get_presence() if health.get("success") else {"success": False}
        return response.send_json({
            "success": bool(health.get("success")),
            "data": {
                "available": bool(health.get("success")),
                "latency_ms": health.get("latency_ms", 0),
                "health": health.get("data"),
                "stats": stats.get("data"),
                "presence": presence.get("data"),
                "client_config": client.get_client_config(),
            },
            "error": None if health.get("success") else health.get("error"),
        })

    @staticmethod
    @require_permission("melodi_websocket.monitor:read")
    async def list_clients(request: Request, response: Response):
        """GET /api/melodi_websocket/clients — Liste paginée des clients connectés."""
        client = WebSocketAPIController._get_client(request)
        channel = WebSocketAPIController._get_query_param(request, "channel")
        user_id = WebSocketAPIController._get_query_param(request, "user_id")
        try:
            page = max(1, int(WebSocketAPIController._get_query_param(request, "page", "1")))
            per_page = max(1, min(100, int(WebSocketAPIController._get_query_param(request, "per_page", "20"))))
        except ValueError:
            page, per_page = 1, 20

        res = await client.get_clients(channel=channel, user_id=user_id)
        if not res.get("success"):
            return response.send_json({"success": False, "error": res.get("error")}, status=502)

        all_clients = (res.get("data") or {}).get("clients") or []
        total = len(all_clients)
        start = (page - 1) * per_page
        items = all_clients[start : start + per_page]
        return response.send_json({
            "success": True,
            "data": items,
            "meta": {"page": page, "per_page": per_page, "total": total},
        })

    @staticmethod
    @require_permission("melodi_websocket.monitor:read")
    async def list_channels(request: Request, response: Response):
        """GET /api/melodi_websocket/channels"""
        client = WebSocketAPIController._get_client(request)
        res = await client.get_channels()
        if not res.get("success"):
            return response.send_json({"success": False, "error": res.get("error")}, status=502)
        return response.send_json({"success": True, "data": res.get("data")})

    @staticmethod
    @require_permission("melodi_websocket.monitor:read")
    async def list_sessions(request: Request, response: Response):
        """GET /api/melodi_websocket/sessions"""
        client = WebSocketAPIController._get_client(request)
        res = await client.get_sessions()
        if not res.get("success"):
            return response.send_json({"success": False, "error": res.get("error")}, status=502)
        return response.send_json({"success": True, "data": res.get("data")})

    @staticmethod
    @require_permission("melodi_websocket.config:write")
    async def disconnect_client(request: Request, response: Response):
        """POST /api/melodi_websocket/clients/disconnect"""
        body = await WebSocketAPIController._read_json(request)
        client_id = str(body.get("client_id") or "").strip()
        user_id = str(body.get("user_id") or "").strip()
        reason = str(body.get("reason") or "").strip()
        if not client_id and not user_id:
            return response.send_json({"success": False, "error": "client_id ou user_id requis."}, status=400)

        client = WebSocketAPIController._get_client(request)
        res = (
            await client.disconnect_client(client_id, reason)
            if client_id
            else await client.disconnect_user(user_id, reason)
        )
        status = 200 if res.get("success") else int(res.get("status_code") or 502)
        return response.send_json(res, status=status)

    @staticmethod
    @require_permission("melodi_websocket.broadcast:write")
    async def broadcast(request: Request, response: Response):
        """POST /api/melodi_websocket/broadcast"""
        body = await WebSocketAPIController._read_json(request)
        event = str(body.get("event") or "").strip()
        if not event:
            return response.send_json({"success": False, "error": "Le champ 'event' est requis."}, status=400)

        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        channels = body.get("channels") if isinstance(body.get("channels"), list) else None
        user_ids = body.get("user_ids") if isinstance(body.get("user_ids"), list) else None
        client = WebSocketAPIController._get_client(request)
        res = await client.broadcast(event, data, channels=channels, user_ids=user_ids)
        status = 200 if res.get("success") else int(res.get("status_code") or 502)
        return response.send_json(res, status=status)

    @staticmethod
    @require_permission("melodi_websocket.config:write")
    async def restart_server(request: Request, response: Response):
        """POST /api/melodi_websocket/server/restart"""
        client = WebSocketAPIController._get_client(request)
        res = await client.restart_server()
        status = 200 if res.get("success") else int(res.get("status_code") or 502)
        return response.send_json(res, status=status)
