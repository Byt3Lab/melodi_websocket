"""Tests unitaires complets pour le module connecteur ``melodi_websocket``."""
from __future__ import annotations

import os
import sys
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from core.component.registry import Registry
from core.page_builder import GlobalAssetRegistry
from core.tasks.registry import TaskRegistry
from modules.melodi_websocket.config import (
    ASSET_HANDLE_CLIENT,
    ASSET_HANDLE_DASHBOARD_WIDGET_CSS,
    ASSET_HANDLE_DASHBOARD_WIDGET_JS,
    MODULE_NAME,
)
from modules.melodi_websocket.controllers.api.websocket_api import WebSocketAPIController
from modules.melodi_websocket.module import MelodiWebSocketModule
from modules.melodi_websocket.services.config_service import _validate_http_url, _validate_ws_url
from modules.melodi_websocket.services.secret_cipher import ENC_PREFIX, decrypt_secret, encrypt_secret
from modules.melodi_websocket.services.ws_client_service import WebSocketClientService


class _FakeResponse:
    """Stub de réponse HTTP ``httpx``."""

    def __init__(self, status_code: int = 200, payload: dict | None = None) -> None:
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.content = b"{}" if payload is not None else b""

    def json(self) -> dict:
        return self._payload


class _DummyMelodiResponse:
    """Stub de ``core.routing.Response``."""

    def send_json(self, data: dict, status: int = 200) -> dict:
        return {"status": status, "body": data}


class TestSecretCipher(unittest.TestCase):
    """Vérifie le chiffrement authentifié au repos du secret WebSocket."""

    def test_encrypt_decrypt_roundtrip(self) -> None:
        app = MagicMock()
        app.config.SECRET_KEY = "unit-test-master-key-123456"
        encrypted = encrypt_secret("melodi_ws_secret_456", app)
        self.assertTrue(encrypted.startswith(ENC_PREFIX))
        self.assertNotIn("melodi_ws_secret_456", encrypted)
        self.assertEqual(decrypt_secret(encrypted, app), "melodi_ws_secret_456")

    def test_decrypt_rejects_plaintext_and_tampering(self) -> None:
        app = MagicMock()
        app.config.SECRET_KEY = "unit-test-master-key-123456"
        with self.assertRaises(ValueError):
            decrypt_secret("legacy-plaintext-not-allowed", app)

        encrypted = encrypt_secret("top_secret", app)
        tampered = encrypted[:-2] + ("AA" if not encrypted.endswith("AA") else "BB")
        with self.assertRaises(ValueError):
            decrypt_secret(tampered, app)


class TestConfigValidation(unittest.TestCase):
    """Vérifie la validation stricte des URLs interne et publique."""

    def test_validate_urls(self) -> None:
        self.assertEqual(_validate_http_url("http://127.0.0.1:8070/", "URL"), "http://127.0.0.1:8070")
        self.assertEqual(_validate_ws_url("wss://ws.example.com/ws/"), "wss://ws.example.com/ws")
        self.assertEqual(_validate_ws_url(""), "")
        with self.assertRaises(ValueError):
            _validate_http_url("ftp://127.0.0.1:8070", "URL")
        with self.assertRaises(ValueError):
            _validate_ws_url("http://ws.example.com/ws")


class TestWebSocketClientService(unittest.IsolatedAsyncioTestCase):
    """Vérifie la façade ``WebSocketClientService`` vers ``melodi_websocket_server``."""

    def setUp(self) -> None:
        self.app = MagicMock()
        self.app.error_tracker = MagicMock()
        self.app.error_tracker.capture_exception = AsyncMock()
        self.client = WebSocketClientService(
            self.app,
            {
                "internal_url": "http://127.0.0.1:8070",
                "public_ws_url": "",
                "secret": "test_secret",
                "timeout_seconds": 3,
                "grace_period_seconds": 120,
                "verify_ssl": True,
                "enabled": True,
            },
        )

    def test_client_config_derives_ws_url_without_secret(self) -> None:
        cfg = self.client.get_client_config()
        self.assertTrue(cfg["available"])
        self.assertEqual(cfg["ws_url"], "ws://127.0.0.1:8070/ws")
        self.assertEqual(cfg["grace_period_seconds"], 120)
        self.assertNotIn("secret", cfg)

    async def test_broadcast_and_publish_helpers(self) -> None:
        fake_http = MagicMock()
        fake_http.is_closed = False
        fake_http.request = AsyncMock(
            return_value=_FakeResponse(200, {"status": "success", "recipients_count": 2})
        )
        self.client._client = fake_http

        res = await self.client.emit_to_user("user_42", "order:paid", {"order_id": 99})
        self.assertTrue(res["success"])
        self.assertEqual(res["data"]["recipients_count"], 2)
        call_kwargs = fake_http.request.call_args.kwargs
        self.assertEqual(call_kwargs["headers"]["X-Internal-Secret"], "test_secret")
        self.assertEqual(call_kwargs["json"]["user_ids"], ["user_42"])

        pub = await self.client.publish(
            "notifications:user_42",
            {"event": "notification:new", "data": {"title": "Hi"}},
        )
        self.assertTrue(pub["success"])
        self.assertEqual(fake_http.request.call_args.kwargs["json"]["channels"], ["notifications:user_42"])

    async def test_network_error_captured_by_error_tracker(self) -> None:
        fake_http = MagicMock()
        fake_http.is_closed = False
        fake_http.request = AsyncMock(side_effect=RuntimeError("connection refused"))
        self.client._client = fake_http

        res = await self.client.get_health()
        self.assertFalse(res["success"])
        self.app.error_tracker.capture_exception.assert_awaited_once()


class TestMelodiWebSocketModuleAndAPI(unittest.IsolatedAsyncioTestCase):
    """Vérifie le cycle de vie du module, les Action Hooks et le contrôleur REST."""

    async def test_module_lifecycle_assets_and_actions(self) -> None:
        registry = GlobalAssetRegistry()
        fake_app = MagicMock()
        fake_app.asset_registry = registry
        fake_app.registry = Registry(fake_app)
        fake_app.db = None
        fake_app.server = None

        mod = MelodiWebSocketModule()
        mod.init(app=fake_app, dirname=MODULE_NAME)
        await mod.load()

        self.assertIs(fake_app.websocket_service, mod.ws_client)
        self.assertTrue(registry.has(ASSET_HANDLE_CLIENT))
        self.assertTrue(registry.has(ASSET_HANDLE_DASHBOARD_WIDGET_CSS))
        self.assertTrue(registry.has(ASSET_HANDLE_DASHBOARD_WIDGET_JS))
        self.assertTrue(TaskRegistry.get_instance().has(f"{MODULE_NAME}.broadcast_async"))

        # Vérifie l'enregistrement et le rendu du widget de tableau de bord
        dashboard_items = fake_app.registry.get_zone("dashboard", user={"is_sudo": True})
        self.assertEqual(len(dashboard_items), 1)
        widget = dashboard_items[0]
        self.assertEqual(widget["title"], "Connexion WebSocket")
        self.assertEqual(widget["required_permission"], f"{MODULE_NAME}.config:read")
        self.assertIn('id="mws-dashboard-widget"', widget["component"])
        self.assertIn('id="mws-w-global-badge"', widget["component"])
        self.assertIn("ws://127.0.0.1:8070/ws", widget["component"])

        # Vérifie les Action Hooks inter-modules
        mod.ws_client.broadcast = AsyncMock(return_value={"success": True, "data": {"recipients_count": 1}})
        res = await mod.action_emit_to_channel({"channel": "orders", "event": "order:new", "data": {"id": 1}})
        self.assertTrue(res["success"])

        avail = await mod.action_is_available()
        self.assertTrue(avail["available"])

        # Arrêt propre
        mod.stop()
        self.assertIsNone(fake_app.websocket_service)
        self.assertFalse(registry.get(ASSET_HANDLE_CLIENT).enabled)
        self.assertFalse(registry.get(ASSET_HANDLE_DASHBOARD_WIDGET_CSS).enabled)
        self.assertFalse(registry.get(ASSET_HANDLE_DASHBOARD_WIDGET_JS).enabled)

    async def test_api_clients_pagination_and_client_config(self) -> None:
        mod = MelodiWebSocketModule()
        mod.ws_client = WebSocketClientService(
            None,
            {"internal_url": "http://127.0.0.1:8070", "public_ws_url": "wss://ws.erp.local/ws", "enabled": True},
        )
        mod.ws_client.get_clients = AsyncMock(
            return_value={
                "success": True,
                "data": {"clients": [{"client_id": f"c_{i}"} for i in range(5)]},
            }
        )

        req = MagicMock()
        req.module = mod
        req.args = {"page": "2", "per_page": "2"}
        res_stub = _DummyMelodiResponse()

        cfg_out = await WebSocketAPIController.client_config(req, res_stub)
        self.assertEqual(cfg_out["status"], 200)
        self.assertEqual(cfg_out["body"]["data"]["ws_url"], "wss://ws.erp.local/ws")

        with patch("core.routing.decorator.require_permission", lambda *a, **kw: (lambda f: f)):
            fn = getattr(WebSocketAPIController.list_clients, "__wrapped__", WebSocketAPIController.list_clients)
            out = await fn(req, res_stub)
            self.assertEqual(out["status"], 200)
            self.assertEqual(len(out["body"]["data"]), 2)
            self.assertEqual(out["body"]["meta"], {"page": 2, "per_page": 2, "total": 5})


if __name__ == "__main__":
    unittest.main()
