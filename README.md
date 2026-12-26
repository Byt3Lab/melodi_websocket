# Module `melodi_websocket` (MELODI ERP)

Module d'infrastructure officiel assurant la connexion temps réel entre **MELODI ERP** et le serveur autonome **Melodi WebSocket Server** (Go).

## Utilisation depuis un autre module MELODI

### 1. Via Action Hooks (recommandé — découplage strict)

```python
# Diffuser un événement à un ou plusieurs utilisateurs
await self.app.hook_manager.action.execute(
    "melodi_websocket",
    "emit_to_user",
    {
        "user_id": "user_42",
        "event": "order:updated",
        "data": {"order_id": 1024, "status": "paid"},
    },
)

# Diffuser sur un canal
await self.app.hook_manager.action.execute(
    "melodi_websocket",
    "emit_to_channel",
    {
        "channel": "pos:kitchen",
        "event": "ticket:new",
        "data": {"ticket_id": 88},
    },
)

# Consulter la présence en ligne
presence = await self.app.hook_manager.action.execute("melodi_websocket", "get_presence", {})
```

### 2. Via la façade `app.websocket_service`

```python
ws = getattr(self.app, "websocket_service", None)
if ws and ws.is_available():
    await ws.emit_to_channel("orders", "order:created", {"id": 42})
```

### 3. Via `TaskManager` (diffusions batch / hors requête HTTP)

```python
await self.app.task_manager.dispatch(
    "melodi_websocket.broadcast_async",
    event="announcement:global",
    data={"title": "Maintenance prévue"},
)
```

### 4. Côté Frontend (TypeScript)

Le module enregistre automatiquement `websocket_manager.js` dans `GlobalAssetRegistry` et expose `window.wsManager` :

```ts
const ws = (window as any).wsManager;
if (ws) {
  ws.subscribe('orders');
  ws.on('order:created', (data: unknown) => {
    console.log('Nouvelle commande', data);
  });
}
```
