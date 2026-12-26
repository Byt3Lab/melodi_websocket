/**
 * Contrôleur temps réel du widget de tableau de bord `melodi_websocket`.
 *
 * Responsabilité unique :
 *   Superviser simultanément l'état de la connexion WebSocket navigateur (`window.wsManager`)
 *   et la santé du serveur (`GET /api/melodi_websocket/status`) afin d'indiquer en direct
 *   si le WebSocket est connecté et fonctionnel.
 */
export {};

type BrowserWsState = 'connected' | 'connecting' | 'reconnecting' | 'disconnected';
type DotTone = 'success' | 'warning' | 'danger' | 'neutral';

interface WsManagerLike {
  readonly is_available: boolean;
  readonly is_server_available: boolean;
  readonly status: BrowserWsState;
  readonly connection_status: { url?: string | null; subscribedChannels?: string[] } | null;
  on(eventName: string, callback: (data: unknown) => void): void;
  checkServerAvailability(): Promise<boolean>;
  connect(): void;
}

interface WsStatusPayload {
  available?: boolean;
  latency_ms?: number;
  health?: {
    active_connections?: number;
    active_channels?: number;
  };
  client_config?: {
    available?: boolean;
    ws_url?: string;
  };
}

interface WsStatusEnvelope {
  success?: boolean;
  data?: WsStatusPayload;
  error?: string | null;
}

interface MelodiGlobals {
  wsManager?: WsManagerLike;
  melodi?: {
    api?: {
      get<T = Record<string, unknown>>(url: string, opts?: Record<string, unknown>): Promise<T>;
    };
    errorTracker?: {
      captureException(err: unknown, context?: Record<string, unknown>): void;
    };
  };
}

interface WidgetLabels {
  checking: string;
  functional: string;
  degraded: string;
  connecting: string;
  reconnecting: string;
  disconnected: string;
  offline: string;
  serverOnline: string;
  serverOffline: string;
  serverDisabled: string;
  notConfigured: string;
}

interface WidgetState {
  browserState: BrowserWsState;
  serverChecked: boolean;
  serverAvailable: boolean;
  serverEnabled: boolean;
  latencyMs: number | null;
  connections: number | null;
  channels: number | null;
  wsUrl: string;
  errorMessage: string | null;
}

function getGlobals(): MelodiGlobals {
  return window as unknown as MelodiGlobals;
}

function readLabels(root: HTMLElement): WidgetLabels {
  const ds = root.dataset;
  return {
    checking: ds.labelChecking || 'Vérification...',
    functional: ds.labelFunctional || 'Connecté & fonctionnel',
    degraded: ds.labelDegraded || 'Dégradé',
    connecting: ds.labelConnecting || 'Connexion...',
    reconnecting: ds.labelReconnecting || 'Reconnexion...',
    disconnected: ds.labelDisconnected || 'Déconnecté',
    offline: ds.labelOffline || 'Hors ligne',
    serverOnline: ds.labelServerOnline || 'Joignable',
    serverOffline: ds.labelServerOffline || 'Inaccessible',
    serverDisabled: ds.labelServerDisabled || 'Désactivé',
    notConfigured: ds.labelNotConfigured || 'Non configuré',
  };
}

function readBrowserState(ws: WsManagerLike | undefined): BrowserWsState {
  if (!ws) return 'disconnected';
  if (ws.is_available || ws.status === 'connected') return 'connected';
  if (ws.status === 'connecting' || ws.status === 'reconnecting') return ws.status;
  return 'disconnected';
}

function setDotTone(el: HTMLElement | null, tone: DotTone): void {
  if (!el) return;
  el.className = `mws-status-dot mws-dot-${tone}`;
}

async function fetchServerStatus(): Promise<WsStatusEnvelope> {
  const melodi = getGlobals().melodi;
  if (melodi?.api) {
    return melodi.api.get<WsStatusEnvelope>('/api/melodi_websocket/status', {
      notifyOnError: false,
      cache: false,
    });
  }
  const resp = await fetch('/api/melodi_websocket/status', {
    credentials: 'same-origin',
    headers: { Accept: 'application/json' },
  });
  return (await resp.json()) as WsStatusEnvelope;
}

function initWebSocketDashboardWidget(): void {
  const root = document.getElementById('mws-dashboard-widget');
  if (!root || root.dataset.mwsBound === '1') return;
  root.dataset.mwsBound = '1';

  const labels = readLabels(root);
  const elGlobalBadge = document.getElementById('mws-w-global-badge');
  const elBrowserDot = document.getElementById('mws-w-browser-dot');
  const elBrowserState = document.getElementById('mws-w-browser-state');
  const elServerDot = document.getElementById('mws-w-server-dot');
  const elServerState = document.getElementById('mws-w-server-state');
  const elConnections = document.getElementById('mws-w-connections');
  const elChannels = document.getElementById('mws-w-channels');
  const elLatency = document.getElementById('mws-w-latency');
  const elEndpoint = document.getElementById('mws-w-endpoint');
  const elError = document.getElementById('mws-w-error');
  const btnRefresh = document.getElementById('mws-w-btn-refresh') as HTMLButtonElement | null;
  const btnReconnect = document.getElementById('mws-w-btn-reconnect') as HTMLButtonElement | null;

  const state: WidgetState = {
    browserState: readBrowserState(getGlobals().wsManager),
    serverChecked: false,
    serverAvailable: false,
    serverEnabled: root.dataset.wsEnabled !== 'false',
    latencyMs: null,
    connections: null,
    channels: null,
    wsUrl: root.dataset.wsUrl || '',
    errorMessage: null,
  };

  const renderBrowserTile = (): void => {
    const map: Record<BrowserWsState, { text: string; tone: DotTone }> = {
      connected: { text: labels.functional, tone: 'success' },
      connecting: { text: labels.connecting, tone: 'warning' },
      reconnecting: { text: labels.reconnecting, tone: 'warning' },
      disconnected: { text: labels.disconnected, tone: 'danger' },
    };
    const info = map[state.browserState];
    setDotTone(elBrowserDot, info.tone);
    if (elBrowserState) elBrowserState.textContent = info.text;
  };

  const renderServerTile = (): void => {
    if (!state.serverChecked) {
      setDotTone(elServerDot, 'neutral');
      if (elServerState) elServerState.textContent = labels.checking;
      return;
    }
    if (!state.serverEnabled) {
      setDotTone(elServerDot, 'neutral');
      if (elServerState) elServerState.textContent = labels.serverDisabled;
      return;
    }
    if (state.serverAvailable) {
      setDotTone(elServerDot, 'success');
      if (elServerState) elServerState.textContent = labels.serverOnline;
    } else {
      setDotTone(elServerDot, 'danger');
      if (elServerState) elServerState.textContent = labels.serverOffline;
    }
  };

  const renderGlobalBadge = (): void => {
    if (!elGlobalBadge) return;
    let badgeClass = 'ds-badge-neutral';
    let text = labels.checking;

    if (state.browserState === 'connected' && (!state.serverChecked || state.serverAvailable)) {
      badgeClass = 'ds-badge-success';
      text = labels.functional;
    } else if (state.browserState === 'connecting') {
      badgeClass = 'ds-badge-warning';
      text = labels.connecting;
    } else if (state.browserState === 'reconnecting') {
      badgeClass = 'ds-badge-warning';
      text = labels.reconnecting;
    } else if (state.serverChecked && (state.serverAvailable || state.browserState === 'connected')) {
      badgeClass = 'ds-badge-warning';
      text = labels.degraded;
    } else if (state.serverChecked) {
      badgeClass = 'ds-badge-danger';
      text = labels.offline;
    }

    elGlobalBadge.className = `ds-badge ds-badge-pill ds-badge-dot flex-shrink-0 ${badgeClass}`;
    elGlobalBadge.textContent = text;
  };

  const render = (): void => {
    renderBrowserTile();
    renderServerTile();
    renderGlobalBadge();

    if (elConnections) elConnections.textContent = state.connections !== null ? String(state.connections) : '-';
    if (elChannels) elChannels.textContent = state.channels !== null ? String(state.channels) : '-';
    if (elLatency) elLatency.textContent = state.latencyMs !== null ? `${state.latencyMs} ms` : '-';
    if (elEndpoint) elEndpoint.textContent = state.wsUrl || labels.notConfigured;

    if (elError) {
      if (state.errorMessage) {
        elError.textContent = state.errorMessage;
        elError.classList.remove('d-none');
      } else {
        elError.textContent = '';
        elError.classList.add('d-none');
      }
    }

    if (btnReconnect) {
      const canReconnect = state.serverEnabled && state.browserState !== 'connected';
      btnReconnect.classList.toggle('d-none', !canReconnect);
    }
  };

  const syncBrowserState = (): void => {
    const ws = getGlobals().wsManager;
    state.browserState = readBrowserState(ws);
    if (ws?.connection_status?.url) {
      state.wsUrl = ws.connection_status.url;
    }
    render();
  };

  const refreshServerStatus = async (): Promise<void> => {
    if (btnRefresh) {
      btnRefresh.disabled = true;
      btnRefresh.classList.add('is-spinning');
    }
    try {
      const res = await fetchServerStatus();
      const d = res?.data || {};
      state.serverChecked = true;
      state.serverAvailable = Boolean(d.available);
      if (typeof d.client_config?.available === 'boolean') {
        state.serverEnabled = d.client_config.available;
      }
      if (d.client_config?.ws_url) {
        state.wsUrl = d.client_config.ws_url;
      }
      state.latencyMs = state.serverAvailable ? (d.latency_ms ?? 0) : null;
      state.connections = state.serverAvailable ? (d.health?.active_connections ?? 0) : null;
      state.channels = state.serverAvailable ? (d.health?.active_channels ?? 0) : null;
      state.errorMessage = state.serverAvailable ? null : (res?.error || null);
    } catch (err) {
      state.serverChecked = true;
      state.serverAvailable = false;
      state.latencyMs = null;
      state.connections = null;
      state.channels = null;
      state.errorMessage = err instanceof Error ? err.message : labels.serverOffline;
      getGlobals().melodi?.errorTracker?.captureException(err, {
        module: 'melodi_websocket',
        error_code: 'melodi_websocket.dashboard_widget.status_failed',
      });
    } finally {
      if (btnRefresh) {
        btnRefresh.disabled = false;
        btnRefresh.classList.remove('is-spinning');
      }
      syncBrowserState();
    }
  };

  const ws = getGlobals().wsManager;
  if (ws) {
    ws.on('status_change', () => syncBrowserState());
  }
  window.addEventListener('melodi:websocket:available', () => {
    syncBrowserState();
    void refreshServerStatus();
  });
  window.addEventListener('melodi:websocket:unavailable', () => syncBrowserState());

  btnRefresh?.addEventListener('click', () => {
    void refreshServerStatus();
  });

  btnReconnect?.addEventListener('click', async () => {
    const mgr = getGlobals().wsManager;
    if (!mgr) return;
    if (btnReconnect) btnReconnect.disabled = true;
    try {
      const ok = await mgr.checkServerAvailability();
      if (ok) mgr.connect();
    } finally {
      if (btnReconnect) btnReconnect.disabled = false;
      void refreshServerStatus();
    }
  });

  render();
  void refreshServerStatus();
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initWebSocketDashboardWidget);
} else {
  initWebSocketDashboardWidget();
}
