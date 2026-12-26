/**
 * Client WebSocket universel MELODI (fourni par le module `melodi_websocket`).
 *
 * Responsabilité unique :
 *   Découvrir la configuration publique via `/api/melodi_websocket/client-config`,
 *   maintenir la connexion temps réel vers `melodi_websocket_server` (reconnexion
 *   exponentielle, période de grâce, réabonnement automatique aux canaux) et exposer
 *   `window.wsManager` + les événements DOM `melodi:websocket:available` / `unavailable`.
 */

type WsListener = (data: unknown) => void;

interface WsClientConfigPayload {
  available?: boolean;
  ws_url?: string;
  grace_period_seconds?: number;
}

interface WsClientConfigEnvelope {
  success?: boolean;
  data?: WsClientConfigPayload;
}

interface WsConnectionStatus {
  status: 'connected';
  url: string | null;
  sessionId: string;
  subscribedChannels: string[];
}

interface WsWindowGlobals {
  wsManager?: MelodiWebSocketManager;
  MelodiWebSocketManager?: typeof MelodiWebSocketManager;
  melodi?: {
    errorTracker?: {
      captureException(err: unknown, context?: Record<string, unknown>): void;
    };
  };
}

class MelodiWebSocketManager {
  private socket: WebSocket | null = null;
  private url: string | null = null;
  private listeners: Map<string, Set<WsListener>> = new Map();
  private subscribedChannels: Set<string> = new Set();
  private reconnectAttempts = 0;
  private readonly maxReconnectDelay = 10000;
  private gracePeriodMs = 180000;
  private graceTimer: number | null = null;
  private availabilityPoller: number | null = null;
  private reconnectTimer: number | null = null;
  private serverAvailable = false;
  public status: 'connecting' | 'connected' | 'reconnecting' | 'disconnected' = 'disconnected';
  public readonly sessionId: string;

  constructor() {
    this.sessionId = this.getOrCreateSessionId();
    if (typeof window !== 'undefined') {
      const handleUnload = (): void => {
        try {
          sessionStorage.setItem('melodi_ws_unloading', 'true');
          sessionStorage.setItem('melodi_ws_last_active', Date.now().toString());
        } catch {
          // Ignore storage quota / privacy mode errors
        }
      };
      window.addEventListener('beforeunload', handleUnload);
      window.addEventListener('pagehide', handleUnload);
      void this.bootstrap();
    }
  }

  public get is_server_available(): boolean {
    return this.serverAvailable;
  }

  public get is_available(): boolean {
    return (
      this.serverAvailable &&
      this.status === 'connected' &&
      this.socket !== null &&
      this.socket.readyState === WebSocket.OPEN
    );
  }

  public get connection_status(): WsConnectionStatus | null {
    if (!this.is_available) return null;
    return {
      status: 'connected',
      url: this.url,
      sessionId: this.sessionId,
      subscribedChannels: Array.from(this.subscribedChannels),
    };
  }

  public async checkServerAvailability(): Promise<boolean> {
    try {
      const resp = await fetch('/api/melodi_websocket/client-config', { credentials: 'same-origin' });
      if (!resp.ok) {
        this.serverAvailable = false;
        return false;
      }
      const envelope = (await resp.json()) as WsClientConfigEnvelope;
      const cfg = envelope?.data || {};
      const wasAvailable = this.serverAvailable;
      this.serverAvailable = Boolean(cfg.available && cfg.ws_url);
      if (cfg.ws_url) {
        this.url = cfg.ws_url;
      }
      if (typeof cfg.grace_period_seconds === 'number' && cfg.grace_period_seconds >= 0) {
        this.gracePeriodMs = cfg.grace_period_seconds * 1000;
      }
      if (!this.serverAvailable && wasAvailable) {
        this.dispatchDomEvent('melodi:websocket:unavailable', { reason: 'Server reported unavailable' });
      }
      return this.serverAvailable;
    } catch {
      this.serverAvailable = false;
      return false;
    }
  }

  public connect(explicitUrl?: string): void {
    if (this.socket && (this.socket.readyState === WebSocket.CONNECTING || this.socket.readyState === WebSocket.OPEN)) {
      return;
    }
    const targetUrl = explicitUrl || this.url;
    if (!this.serverAvailable || !targetUrl) {
      this.startAvailabilityPoller();
      return;
    }

    const wsUrl = this.buildConnectionUrl(targetUrl);
    this.status = this.reconnectAttempts > 0 ? 'reconnecting' : 'connecting';

    try {
      this.socket = new WebSocket(wsUrl);
    } catch (err) {
      this.captureError(err, 'melodi_websocket.client.connect_failed');
      this.scheduleReconnect();
      return;
    }

    this.socket.onopen = (): void => {
      this.reconnectAttempts = 0;
      this.status = 'connected';
      if (this.graceTimer !== null) {
        window.clearTimeout(this.graceTimer);
        this.graceTimer = null;
      }
      try {
        sessionStorage.removeItem('melodi_ws_unloading');
        sessionStorage.setItem('melodi_ws_last_active', Date.now().toString());
      } catch {
        // Ignore storage errors
      }
      this.resubscribeChannels();
      this.emit('status_change', { status: 'connected' });
      this.dispatchDomEvent('melodi:websocket:available', this.connection_status);
    };

    this.socket.onmessage = (evt: MessageEvent<string>): void => {
      try {
        sessionStorage.setItem('melodi_ws_last_active', Date.now().toString());
      } catch {
        // Ignore storage errors
      }
      this.handleMessage(evt.data);
    };

    this.socket.onclose = async (evt: CloseEvent): Promise<void> => {
      this.socket = null;
      const stillAvailable = await this.checkServerAvailability();
      if (!stillAvailable) {
        this.status = 'disconnected';
        this.emit('status_change', { status: 'disconnected', inGracePeriod: false });
        this.emit('close', evt);
        this.dispatchDomEvent('melodi:websocket:unavailable', { code: evt.code, inGracePeriod: false });
        this.startAvailabilityPoller();
        return;
      }

      this.status = 'reconnecting';
      this.emit('status_change', { status: 'reconnecting', inGracePeriod: true, code: evt.code });
      this.dispatchDomEvent('melodi:websocket:unavailable', { code: evt.code, inGracePeriod: true });
      if (this.graceTimer === null && this.gracePeriodMs > 0) {
        this.graceTimer = window.setTimeout(() => {
          this.status = 'disconnected';
          this.graceTimer = null;
          this.emit('status_change', { status: 'disconnected', inGracePeriod: false });
        }, this.gracePeriodMs);
      }
      this.scheduleReconnect();
    };

    this.socket.onerror = (evt: Event): void => {
      this.emit('error', evt);
    };
  }

  public on(eventName: string, callback: WsListener): void {
    if (!this.listeners.has(eventName)) {
      this.listeners.set(eventName, new Set());
    }
    this.listeners.get(eventName)?.add(callback);
  }

  public off(eventName: string, callback: WsListener): void {
    this.listeners.get(eventName)?.delete(callback);
  }

  public subscribe(channel: string): void {
    if (!channel) return;
    this.subscribedChannels.add(channel);
    this.send('subscribe', { channel });
  }

  public unsubscribe(channel: string): void {
    if (!channel) return;
    this.subscribedChannels.delete(channel);
    this.send('unsubscribe', { channel });
  }

  public send(action: string, params: Record<string, unknown> = {}): void {
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN) return;
    try {
      this.socket.send(JSON.stringify({ action, ...params }));
    } catch (err) {
      this.captureError(err, 'melodi_websocket.client.send_failed');
    }
  }

  public disconnect(): void {
    if (this.reconnectTimer !== null) {
      window.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.availabilityPoller !== null) {
      window.clearInterval(this.availabilityPoller);
      this.availabilityPoller = null;
    }
    if (this.socket) {
      this.socket.onclose = null;
      this.socket.close();
      this.socket = null;
    }
    this.status = 'disconnected';
  }

  private async bootstrap(): Promise<void> {
    const ok = await this.checkServerAvailability();
    if (ok && this.url) {
      this.connect(this.url);
    } else {
      this.startAvailabilityPoller();
    }
  }

  private buildConnectionUrl(baseWsUrl: string): string {
    const sep = baseWsUrl.includes('?') ? '&' : '?';
    let full = `${baseWsUrl}${sep}session_id=${encodeURIComponent(this.sessionId)}`;
    const token = this.readAuthToken();
    if (token) {
      full += `&token=${encodeURIComponent(token)}`;
    }
    return full;
  }

  private readAuthToken(): string {
    try {
      return localStorage.getItem('access_token') || localStorage.getItem('melodi_token') || '';
    } catch {
      return '';
    }
  }

  private resubscribeChannels(): void {
    this.subscribedChannels.forEach((channel) => {
      this.send('subscribe', { channel });
    });
  }

  private handleMessage(raw: string): void {
    const lines = raw.split('\n').filter((line) => line.trim().length > 0);
    for (const line of lines) {
      try {
        const msg = JSON.parse(line) as { event?: string; type?: string; data?: unknown };
        this.emit('message', msg);
        if (msg.type) {
          this.emit(msg.type, msg.data ?? msg);
        }
        if (msg.event) {
          this.emit(msg.event, msg.data ?? msg);
        }
      } catch {
        // Ignore malformed frame
      }
    }
  }

  private emit(eventName: string, payload: unknown): void {
    const callbacks = this.listeners.get(eventName);
    if (!callbacks) return;
    callbacks.forEach((cb) => {
      try {
        cb(payload);
      } catch (err) {
        this.captureError(err, 'melodi_websocket.client.listener_failed');
      }
    });
  }

  private dispatchDomEvent(name: string, detail: unknown): void {
    if (typeof document !== 'undefined') {
      document.dispatchEvent(new CustomEvent(name, { detail }));
    }
    if (typeof window !== 'undefined') {
      window.dispatchEvent(new CustomEvent(name, { detail }));
    }
  }

  private scheduleReconnect(): void {
    if (this.reconnectTimer !== null) return;
    const delay = Math.min(1000 * Math.pow(2, this.reconnectAttempts), this.maxReconnectDelay);
    this.reconnectAttempts += 1;
    this.reconnectTimer = window.setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }

  private startAvailabilityPoller(): void {
    if (this.availabilityPoller !== null) return;
    this.availabilityPoller = window.setInterval(async () => {
      const avail = await this.checkServerAvailability();
      if (avail && this.availabilityPoller !== null) {
        window.clearInterval(this.availabilityPoller);
        this.availabilityPoller = null;
        this.connect();
      }
    }, 30000);
  }

  private getOrCreateSessionId(): string {
    const fallback = `sess_${Math.random().toString(36).slice(2, 14)}`;
    try {
      const existing = sessionStorage.getItem('melodi_ws_session_id');
      if (existing) return existing;
      sessionStorage.setItem('melodi_ws_session_id', fallback);
      return fallback;
    } catch {
      return fallback;
    }
  }

  private captureError(err: unknown, code: string): void {
    (window as unknown as WsWindowGlobals).melodi?.errorTracker?.captureException(err, {
      module: 'melodi_websocket',
      error_code: code,
    });
  }
}

if (typeof window !== 'undefined') {
  const win = window as unknown as WsWindowGlobals;
  win.MelodiWebSocketManager = MelodiWebSocketManager;
  win.wsManager = new MelodiWebSocketManager();
}
