(function (root) {
  'use strict';

  const URL_KEY = 'ebike_paiou_gas_url_v1';
  const TOKEN_KEY = 'ebike_paiou_gas_token_v1';
  const VERIFIED_KEY = 'ebike_paiou_gas_verified_v1';
  const PRUNE_DAYS = 30;

  const GasWebAppTransport = {
    async post(url, bodyStr, headers) {
      const res = await root.fetch(url, {
        method: 'POST',
        headers: headers || { 'Content-Type': 'text/plain;charset=utf-8' },
        body: bodyStr,
        redirect: 'follow',
      });
      if (!res.ok) {
        throw new Error('HTTP ' + res.status);
      }
      const txt = await res.text();
      return JSON.parse(txt);
    },
  };

  let _transport = GasWebAppTransport;
  let _syncPromise = null;
  let _state = {
    status: 'LOCAL_ONLY',
    pendingCount: 0,
    lastSyncedAt: null,
    message: 'Not configured',
  };
  const _listeners = new Set();

  function notify(patch) {
    _state = Object.assign({}, _state, patch);
    const snap = Object.assign({}, _state);
    _listeners.forEach((fn) => {
      try { fn(snap); } catch (_) {}
    });
  }

  function safeStorageGet(k) {
    try { return root.localStorage.getItem(k) || ''; } catch (_) { return ''; }
  }

  function safeStorageSet(k, v) {
    try {
      if (v) root.localStorage.setItem(k, v);
      else root.localStorage.removeItem(k);
    } catch (_) {}
  }

  const EbikeSync = {
    URL_KEY,
    TOKEN_KEY,
    VERIFIED_KEY,

    subscribe(fn) {
      if (typeof fn === 'function') _listeners.add(fn);
      return () => _listeners.delete(fn);
    },

    getState() {
      return Object.assign({}, _state);
    },

    getConfig() {
      return {
        url: safeStorageGet(URL_KEY).trim(),
        token: safeStorageGet(TOKEN_KEY).trim(),
      };
    },

    isVerified() {
      const cfg = this.getConfig();
      return !!(cfg.url && cfg.token && safeStorageGet(VERIFIED_KEY));
    },

    saveConfig(url, token) {
      const cleanUrl = String(url || '').trim();
      const cleanTok = String(token || '').trim();
      const prev = this.getConfig();
      safeStorageSet(URL_KEY, cleanUrl);
      safeStorageSet(TOKEN_KEY, cleanTok);
      if (cleanUrl !== prev.url || cleanTok !== prev.token || !cleanUrl || !cleanTok) {
        safeStorageSet(VERIFIED_KEY, '');
      }
      notify({
        status: cleanUrl && cleanTok ? 'IDLE' : 'LOCAL_ONLY',
        message: cleanUrl && cleanTok ? 'Saved locally' : 'Not configured',
      });
      return { url: cleanUrl, token: cleanTok };
    },

    clearConfig() {
      safeStorageSet(URL_KEY, '');
      safeStorageSet(TOKEN_KEY, '');
      safeStorageSet(VERIFIED_KEY, '');
      notify({ status: 'LOCAL_ONLY', message: 'Removed — re-configure to sync' });
    },

    setTransport(customTransport) {
      _transport = customTransport || GasWebAppTransport;
    },

    async refreshPendingCount() {
      if (!root.EbikeDB) return 0;
      const pending = await root.EbikeDB.getPendingTrips();
      notify({ pendingCount: pending.length });
      return pending.length;
    },

    async testConnection() {
      const cfg = this.getConfig();
      if (!cfg.url || !cfg.token) {
        const missing = !cfg.url && !cfg.token ? 'GAS URL & API Token' : (!cfg.url ? 'GAS URL' : 'API Token');
        notify({ status: 'LOCAL_ONLY', message: 'Missing ' + missing });
        return { ok: false, error: 'Missing ' + missing };
      }
      notify({ status: 'SYNCING', message: 'Pinging GAS...' });
      try {
        const resp = await _transport.post(
          cfg.url,
          JSON.stringify({ action: 'PING', token: cfg.token }),
          { 'Content-Type': 'text/plain;charset=utf-8' }
        );
        if (!resp || resp.status !== 'OK') {
          throw new Error((resp && resp.error) || 'Invalid PING reply');
        }
        safeStorageSet(VERIFIED_KEY, String(Date.now()));
        notify({ status: 'SYNCED', message: 'GAS reachable' });
        return { ok: true, response: resp };
      } catch (err) {
        notify({ status: 'ERROR', message: err.message || 'Ping failed' });
        return { ok: false, error: err.message || String(err) };
      }
    },

    async syncPending(reason = 'manual') {
      if (_syncPromise) return _syncPromise;
      _syncPromise = (async () => {
        if (!root.EbikeDB) return { ok: false, synced: 0, error: 'DB missing' };
        const pending = await root.EbikeDB.getPendingTrips();
        const cfg = this.getConfig();
        if (!cfg.url || !cfg.token) {
          notify({ status: 'LOCAL_ONLY', pendingCount: pending.length, message: 'GAS URL/Token not set' });
          return { ok: false, synced: 0, pending: pending.length, skipped: 'unconfigured' };
        }
        if (pending.length === 0) {
          notify({ status: 'SYNCED', pendingCount: 0, message: 'All trips synced' });
          return { ok: true, synced: 0, pending: 0 };
        }
        if (typeof root.navigator !== 'undefined' && root.navigator.onLine === false) {
          notify({ status: 'OFFLINE_PENDING', pendingCount: pending.length, message: 'Offline queue waiting' });
          return { ok: false, synced: 0, pending: pending.length, offline: true };
        }

        notify({ status: 'SYNCING', pendingCount: pending.length, message: 'Syncing (' + reason + ')...' });
        let synced = 0;
        let remaining = pending.length;
        for (const trip of pending) {
          try {
            const logs = await root.EbikeDB.getLogsForTrip(trip.trip_id);
            const payload = {
              action: 'SYNC_TRIP',
              token: cfg.token,
              trip,
              logs,
            };
            const resp = await _transport.post(
              cfg.url,
              JSON.stringify(payload),
              { 'Content-Type': 'text/plain;charset=utf-8' }
            );
            if (!resp || resp.status !== 'OK') {
              throw new Error((resp && resp.error) || 'Sync rejected');
            }
            const nowMs = Date.now();
            await root.EbikeDB.markTripSynced(trip.trip_id, nowMs);
            synced += 1;
            remaining -= 1;
            notify({ status: 'SYNCING', pendingCount: remaining, lastSyncedAt: nowMs });
          } catch (err) {
            notify({
              status: 'OFFLINE_PENDING',
              pendingCount: remaining,
              message: err && err.message ? err.message : 'Sync paused',
            });
            return { ok: false, synced, pending: remaining, error: err.message || String(err) };
          }
        }

        await root.EbikeDB.pruneSyncedLogsOlderThan(PRUNE_DAYS);
        notify({ status: 'SYNCED', pendingCount: 0, lastSyncedAt: Date.now(), message: 'Synced ' + synced + ' trip(s)' });
        return { ok: true, synced, pending: 0 };
      })();

      try {
        return await _syncPromise;
      } finally {
        _syncPromise = null;
      }
    },

    init() {
      const cfg = this.getConfig();
      notify({
        status: cfg.url && cfg.token ? 'IDLE' : 'LOCAL_ONLY',
        message: cfg.url && cfg.token ? 'Ready' : 'Not configured',
      });
      if (root.addEventListener) {
        root.addEventListener('online', () => {
          this.syncPending('online');
        });
      }
      return this.syncPending('init');
    },
  };

  root.EbikeSync = EbikeSync;
})(window);
