/**
 * SPA d'administration du module `melodi_websocket` (/admin/melodi_websocket).
 * Utilise exclusivement `window.melodi.api` et `window.melodi.errorTracker`.
 */
export {};

interface WsConfigData {
  internal_url?: string;
  public_ws_url?: string;
  has_secret?: boolean;
  timeout_seconds?: number;
  grace_period_seconds?: number;
  verify_ssl?: boolean;
  enabled?: boolean;
}

interface WsStatusData {
  available?: boolean;
  latency_ms?: number;
  health?: {
    scale_mode?: string;
    active_connections?: number;
    active_channels?: number;
  };
  stats?: {
    sessions?: {
      total_sessions?: number;
      grace_sessions_count?: number;
    };
  };
}

interface WsClientRow {
  client_id: string;
  user_id?: string;
  channels?: string[];
  remote_ip?: string;
}

interface MelodiApiResponse<T = Record<string, unknown>> {
  success?: boolean;
  message?: string;
  error?: string;
  data?: T;
  meta?: {
    page?: number;
    per_page?: number;
    total?: number;
  };
}

interface MelodiGlobal {
  api: {
    get<T = Record<string, unknown>>(url: string, opts?: Record<string, unknown>): Promise<MelodiApiResponse<T>>;
    post<T = Record<string, unknown>>(
      url: string,
      body: Record<string, unknown>,
      opts?: Record<string, unknown>,
    ): Promise<MelodiApiResponse<T>>;
  };
  errorTracker?: {
    captureException(err: unknown, context?: Record<string, unknown>): void;
  };
}

function getMelodi(): MelodiGlobal | undefined {
  return (window as unknown as { melodi?: MelodiGlobal }).melodi;
}

function extractApiError(err: unknown, fallback: string): string {
  const e = err as { data?: { error?: string }; message?: string } | null;
  return e?.data?.error || e?.message || fallback;
}

function parseCsvList(raw: string): string[] {
  return raw
    .split(',')
    .map((item) => item.trim())
    .filter((item) => item.length > 0);
}

function initMelodiWebSocketAdmin(): void {
  const root = document.getElementById('melodi-websocket-admin-root');
  if (!root) return;

  const feedback = document.getElementById('mws-feedback');
  const liveBadge = document.getElementById('mws-live-badge');
  const secretStatus = document.getElementById('mws-secret-status');
  const secretBadge = document.getElementById('mws-secret-badge');
  const btnToggleSecret = document.getElementById('mws-btn-toggle-secret') as HTMLButtonElement | null;
  const tabClientsCount = document.getElementById('mws-tab-clients-count');
  const filterInput = document.getElementById('mws-clients-filter') as HTMLInputElement | null;
  const formConfig = document.getElementById('mws-config-form') as HTMLFormElement | null;
  const formBroadcast = document.getElementById('mws-broadcast-form') as HTMLFormElement | null;
  const btnSave = document.getElementById('mws-btn-save') as HTMLButtonElement | null;
  const btnTest = document.getElementById('mws-btn-test') as HTMLButtonElement | null;
  const btnRefresh = document.getElementById('mws-btn-refresh') as HTMLButtonElement | null;
  const btnReloadClients = document.getElementById('mws-btn-reload-clients') as HTMLButtonElement | null;

  const elInternalUrl = document.getElementById('mws-internal-url') as HTMLInputElement | null;
  const elPublicWsUrl = document.getElementById('mws-public-ws-url') as HTMLInputElement | null;
  const elSecret = document.getElementById('mws-secret') as HTMLInputElement | null;
  const elTimeout = document.getElementById('mws-timeout') as HTMLInputElement | null;
  const elGrace = document.getElementById('mws-grace') as HTMLInputElement | null;
  const elEnabled = document.getElementById('mws-enabled') as HTMLInputElement | null;
  const elVerifySsl = document.getElementById('mws-verify-ssl') as HTMLInputElement | null;

  const kpiConnections = document.getElementById('mws-kpi-connections');
  const kpiChannels = document.getElementById('mws-kpi-channels');
  const kpiSessions = document.getElementById('mws-kpi-sessions');
  const kpiMode = document.getElementById('mws-kpi-mode');
  const clientsTbody = document.getElementById('mws-clients-tbody');
  const paginationEl = document.getElementById('mws-clients-pagination');

  let currentPage = 1;
  let currentPerPage = 20;

  const showFeedback = (ok: boolean, msg: string): void => {
    if (!feedback) return;
    feedback.className = `ds-alert ${ok ? 'ds-alert-success' : 'ds-alert-danger'} mb-3 small`;
    feedback.textContent = msg;
  };

  const captureError = (err: unknown, code: string): void => {
    getMelodi()?.errorTracker?.captureException(err, { module: 'melodi_websocket', error_code: code });
  };

  const readConfigPayload = (): Record<string, unknown> => ({
    internal_url: elInternalUrl?.value.trim() || '',
    public_ws_url: elPublicWsUrl?.value.trim() || '',
    secret: elSecret?.value.trim() || '',
    timeout_seconds: Number(elTimeout?.value || 5),
    grace_period_seconds: Number(elGrace?.value || 180),
    enabled: Boolean(elEnabled?.checked),
    verify_ssl: Boolean(elVerifySsl?.checked),
  });

  const loadConfig = async (): Promise<void> => {
    const melodi = getMelodi();
    if (!melodi?.api) return;
    try {
      const res = await melodi.api.get<WsConfigData>('/api/melodi_websocket/config', { notifyOnError: false });
      const d = res?.data || {};
      if (elInternalUrl) elInternalUrl.value = d.internal_url || 'http://127.0.0.1:8070';
      if (elPublicWsUrl) elPublicWsUrl.value = d.public_ws_url || '';
      if (elTimeout) elTimeout.value = String(d.timeout_seconds ?? 5);
      if (elGrace) elGrace.value = String(d.grace_period_seconds ?? 180);
      if (elEnabled) elEnabled.checked = d.enabled !== false;
      if (elVerifySsl) elVerifySsl.checked = d.verify_ssl !== false;
      if (secretStatus) {
        secretStatus.textContent = d.has_secret
          ? 'Un secret interne est enregistré et chiffré en base.'
          : 'Aucun secret configuré.';
      }
      if (secretBadge) {
        secretBadge.className = `ds-badge ds-badge-pill ${d.has_secret ? 'ds-badge-success' : 'ds-badge-warning'}`;
        secretBadge.textContent = d.has_secret ? 'Chiffré' : 'Non défini';
      }
    } catch (err) {
      captureError(err, 'melodi_websocket.spa.load_config_failed');
      showFeedback(false, extractApiError(err, 'Impossible de charger la configuration.'));
    }
  };

  const loadStatus = async (): Promise<void> => {
    const melodi = getMelodi();
    if (!melodi?.api) return;
    try {
      const res = await melodi.api.get<WsStatusData>('/api/melodi_websocket/status', { notifyOnError: false });
      const d = res?.data || {};
      const ok = Boolean(d.available);
      if (liveBadge) {
        liveBadge.className = `ds-badge ds-badge-pill ds-badge-dot ${ok ? 'ds-badge-success' : 'ds-badge-danger'}`;
        liveBadge.textContent = ok ? `En ligne (${d.latency_ms ?? 0} ms)` : 'Hors ligne';
      }
      const activeCount = d.health?.active_connections ?? 0;
      if (kpiConnections) kpiConnections.textContent = String(activeCount);
      if (tabClientsCount) tabClientsCount.textContent = String(activeCount);
      if (kpiChannels) kpiChannels.textContent = String(d.health?.active_channels ?? 0);
      if (kpiSessions) {
        const total = d.stats?.sessions?.total_sessions ?? 0;
        const grace = d.stats?.sessions?.grace_sessions_count ?? 0;
        kpiSessions.textContent = `${total} / ${grace}`;
      }
      if (kpiMode) kpiMode.textContent = `${d.health?.scale_mode || '-'} (${d.latency_ms ?? 0} ms)`;
    } catch (err) {
      captureError(err, 'melodi_websocket.spa.load_status_failed');
      if (liveBadge) {
        liveBadge.className = 'ds-badge ds-badge-pill ds-badge-dot ds-badge-danger';
        liveBadge.textContent = 'Hors ligne';
      }
    }
  };

  const renderClients = (rows: WsClientRow[], total: number): void => {
    if (!clientsTbody) return;
    clientsTbody.innerHTML = '';
    if (rows.length === 0) {
      const tr = document.createElement('tr');
      tr.innerHTML = '<td colspan="5" class="text-center text-muted small py-3">Aucun client connecté.</td>';
      clientsTbody.appendChild(tr);
    } else {
      for (const row of rows) {
        const tr = document.createElement('tr');
        const tdId = document.createElement('td');
        tdId.className = 'small font-monospace';
        tdId.textContent = row.client_id;

        const tdUser = document.createElement('td');
        tdUser.className = 'small';
        tdUser.textContent = row.user_id || '-';

        const tdChannels = document.createElement('td');
        tdChannels.className = 'small';
        tdChannels.textContent = (row.channels || []).join(', ') || '-';

        const tdIp = document.createElement('td');
        tdIp.className = 'small';
        tdIp.textContent = row.remote_ip || '-';

        const tdActions = document.createElement('td');
        tdActions.className = 'text-end';
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'ds-btn ds-btn-outline ds-btn-sm';
        btn.textContent = 'Déconnecter';
        btn.addEventListener('click', () => {
          void disconnectClient(row.client_id);
        });
        tdActions.appendChild(btn);

        tr.append(tdId, tdUser, tdChannels, tdIp, tdActions);
        clientsTbody.appendChild(tr);
      }
    }
    if (paginationEl) {
      paginationEl.setAttribute('page', String(currentPage));
      paginationEl.setAttribute('per-page', String(currentPerPage));
      paginationEl.setAttribute('total', String(total));
    }
  };

  const loadClients = async (): Promise<void> => {
    const melodi = getMelodi();
    if (!melodi?.api) return;
    try {
      const q = filterInput?.value.trim() || '';
      const params = new URLSearchParams({
        page: String(currentPage),
        per_page: String(currentPerPage),
      });
      if (q) {
        params.set('channel', q);
      }
      const res = await melodi.api.get<WsClientRow[]>(
        `/api/melodi_websocket/clients?${params.toString()}`,
        { notifyOnError: false },
      );
      const total = res?.meta?.total ?? 0;
      if (tabClientsCount && !q) tabClientsCount.textContent = String(total);
      renderClients(res?.data || [], total);
    } catch (err) {
      captureError(err, 'melodi_websocket.spa.load_clients_failed');
      renderClients([], 0);
    }
  };

  const disconnectClient = async (clientId: string): Promise<void> => {
    const melodi = getMelodi();
    if (!melodi?.api) return;
    try {
      const res = await melodi.api.post('/api/melodi_websocket/clients/disconnect', { client_id: clientId });
      showFeedback(Boolean(res?.success), res?.success ? `Client ${clientId} déconnecté.` : res?.error || 'Échec.');
      await Promise.all([loadStatus(), loadClients()]);
    } catch (err) {
      captureError(err, 'melodi_websocket.spa.disconnect_failed');
      showFeedback(false, extractApiError(err, 'Échec de déconnexion du client.'));
    }
  };

  // Navigation onglets (Segmented Control + ARIA)
  root.querySelectorAll<HTMLButtonElement>('[data-mws-tab]').forEach((tabBtn) => {
    tabBtn.addEventListener('click', () => {
      const target = tabBtn.dataset.mwsTab;
      root.querySelectorAll<HTMLButtonElement>('[data-mws-tab]').forEach((b) => {
        const isActive = b === tabBtn;
        b.classList.toggle('active', isActive);
        b.setAttribute('aria-selected', String(isActive));
      });
      root.querySelectorAll<HTMLElement>('[data-mws-panel]').forEach((panel) => {
        panel.classList.toggle('d-none', panel.dataset.mwsPanel !== target);
      });
      if (target === 'monitor') {
        void Promise.all([loadStatus(), loadClients()]);
      }
    });
  });

  // Visibilité du secret
  btnToggleSecret?.addEventListener('click', () => {
    if (!elSecret) return;
    elSecret.type = elSecret.type === 'password' ? 'text' : 'password';
  });

  // Recherche clients avec debounce 300ms
  let filterDebounce: number | null = null;
  filterInput?.addEventListener('input', () => {
    if (filterDebounce !== null) window.clearTimeout(filterDebounce);
    filterDebounce = window.setTimeout(() => {
      currentPage = 1;
      void loadClients();
    }, 300);
  });

  paginationEl?.addEventListener('page-change', (evt: Event) => {
    const detail = (evt as CustomEvent<{ page?: number }>).detail;
    if (detail?.page) {
      currentPage = detail.page;
      void loadClients();
    }
  });

  paginationEl?.addEventListener('per-page-change', (evt: Event) => {
    const detail = (evt as CustomEvent<{ perPage?: number }>).detail;
    if (detail?.perPage) {
      currentPerPage = detail.perPage;
      currentPage = 1;
      void loadClients();
    }
  });

  btnTest?.addEventListener('click', async () => {
    const melodi = getMelodi();
    if (!melodi?.api) return;
    btnTest.disabled = true;
    try {
      const res = await melodi.api.post('/api/melodi_websocket/test-connection', readConfigPayload());
      showFeedback(Boolean(res?.success), res?.message || res?.error || 'Test terminé.');
    } catch (err) {
      captureError(err, 'melodi_websocket.spa.test_failed');
      showFeedback(false, extractApiError(err, 'Échec du test de connexion.'));
    } finally {
      btnTest.disabled = false;
    }
  });

  formConfig?.addEventListener('submit', async (evt: SubmitEvent) => {
    evt.preventDefault();
    const melodi = getMelodi();
    if (!melodi?.api) return;
    if (btnSave) btnSave.disabled = true;
    try {
      const res = await melodi.api.post('/api/melodi_websocket/config', readConfigPayload());
      showFeedback(Boolean(res?.success), res?.message || 'Configuration enregistrée.');
      if (elSecret) elSecret.value = '';
      await Promise.all([loadConfig(), loadStatus()]);
    } catch (err) {
      captureError(err, 'melodi_websocket.spa.save_failed');
      showFeedback(false, extractApiError(err, 'Erreur lors de l’enregistrement.'));
    } finally {
      if (btnSave) btnSave.disabled = false;
    }
  });

  formBroadcast?.addEventListener('submit', async (evt: SubmitEvent) => {
    evt.preventDefault();
    const melodi = getMelodi();
    if (!melodi?.api) return;
    const eventInput = document.getElementById('mws-bc-event') as HTMLInputElement | null;
    const chanInput = document.getElementById('mws-bc-channels') as HTMLInputElement | null;
    const userInput = document.getElementById('mws-bc-users') as HTMLInputElement | null;
    const dataInput = document.getElementById('mws-bc-data') as HTMLTextAreaElement | null;

    let parsedData: Record<string, unknown> = {};
    try {
      parsedData = JSON.parse(dataInput?.value || '{}') as Record<string, unknown>;
    } catch {
      showFeedback(false, 'Le champ Données JSON est invalide.');
      return;
    }

    try {
      const res = await melodi.api.post('/api/melodi_websocket/broadcast', {
        event: eventInput?.value.trim() || 'melodi:test',
        channels: parseCsvList(chanInput?.value || ''),
        user_ids: parseCsvList(userInput?.value || ''),
        data: parsedData,
      });
      showFeedback(Boolean(res?.success), res?.success ? 'Broadcast envoyé avec succès.' : res?.error || 'Échec.');
    } catch (err) {
      captureError(err, 'melodi_websocket.spa.broadcast_failed');
      showFeedback(false, extractApiError(err, 'Échec de l’envoi du broadcast.'));
    }
  });

  btnRefresh?.addEventListener('click', () => {
    void Promise.all([loadConfig(), loadStatus()]);
  });
  btnReloadClients?.addEventListener('click', () => {
    void loadClients();
  });

  void Promise.all([loadConfig(), loadStatus()]);
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initMelodiWebSocketAdmin);
} else {
  initMelodiWebSocketAdmin();
}
