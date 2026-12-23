(function (root) {
  'use strict';

  const MAX_ATTEMPTS = 8;
  const BASE_BACKOFF_MS = 30000;
  const MAX_BACKOFF_MS = 6 * 3600 * 1000;
  const PREF_UNMETERED_KEY = 'ebike_daq_unmetered_only_v1';
  const PREF_RETAIN_DAYS_KEY = 'ebike_daq_retain_days_v1';
  const SYNC_TAG = 'daq-sync';

  function computeBackoffMs(attempts, rngFn) {
    const base = Math.min(Math.pow(2, Math.max(0, attempts)) * BASE_BACKOFF_MS, MAX_BACKOFF_MS);
    const r = typeof rngFn === 'function' ? rngFn() : Math.random();
    const jitter = 1 + (r * 0.4 - 0.2); // ±20%
    return Math.round(base * jitter);
  }

  async function blobToBase64(blob) {
    const ab = await blob.arrayBuffer();
    const u8 = new Uint8Array(ab);
    let bin = '';
    const step = 0x8000;
    for (let i = 0; i < u8.length; i += step) {
      bin += String.fromCharCode.apply(null, u8.subarray(i, Math.min(i + step, u8.length)));
    }
    if (typeof root.btoa === 'function') return root.btoa(bin);
    return Buffer.from(u8).toString('base64');
  }

  function createGasDaqTransport(getConfigFn, fetchFn) {
    const getCfg = getConfigFn || (() => (root.EbikeSync ? root.EbikeSync.getConfig() : { url: '', token: '' }));
    const doFetch = fetchFn || ((u, opt) => root.fetch(u, opt));

    async function post(bodyObj) {
      const cfg = getCfg();
      if (!cfg.url || !cfg.token) {
        const err = new Error('GAS URL/Token not configured');
        err.code = 'UNCONFIGURED';
        throw err;
      }
      const res = await doFetch(cfg.url, {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain;charset=utf-8' },
        body: JSON.stringify(Object.assign({ token: cfg.token }, bodyObj)),
        redirect: 'follow',
      });
      if (res.status === 401 || res.status === 403) {
        const err = new Error('HTTP ' + res.status);
        err.code = 'AUTH';
        throw err;
      }
      if (res.status === 507) {
        const err = new Error('Drive full (HTTP 507)');
        err.code = 'DRIVE_FULL';
        throw err;
      }
      if (!res.ok) {
        const err = new Error('HTTP ' + res.status);
        err.status = res.status;
        throw err;
      }
      const json = JSON.parse(await res.text());
      if (!json || json.status !== 'OK') {
        const msg = (json && json.error) || 'GAS error';
        const err = new Error(msg);
        if (msg === 'UNAUTHORIZED') err.code = 'AUTH';
        if (msg === 'CONFLICT') err.code = 'CONFLICT';
        if (msg === 'QUOTA' || msg === 'DRIVE_FULL') err.code = 'DRIVE_FULL';
        throw err;
      }
      return json;
    }

    return {
      async head(sid) {
        return post({ action: 'DAQ_HEAD', session_id: sid });
      },
      async init(session) {
        return post({
          action: 'DAQ_INIT',
          session_id: session.session_id,
          bytes: session.bytes,
          parts: session.parts,
          manifest_sha256: session.sha256,
        });
      },
      async putPart(token, partMeta, data, sha256) {
        const b64 = await blobToBase64(data);
        return post({
          action: 'DAQ_PART',
          session_id: token,
          part: partMeta.part,
          filename: partMeta.filename,
          sha256,
          b64,
        });
      },
      async commit(token, session) {
        return post({
          action: 'DAQ_COMMIT',
          session_id: token,
          bytes: session.bytes,
          parts: session.parts,
          frames: session.frames,
          fmt: session.fmt,
          gz: session.gz,
          manifest_sha256: session.sha256,
          part_list: session.part_list,
        });
      },
    };
  }

  function safeLsGet(k) {
    try { return root.localStorage ? root.localStorage.getItem(k) : null; } catch (_) { return null; }
  }
  function safeLsSet(k, v) {
    try { if (root.localStorage) root.localStorage.setItem(k, v); } catch (_) {}
  }

  function isUnmeteredAllowed(unmeteredOnly) {
    if (!unmeteredOnly) return true;
    const nav = root.navigator;
    const conn = nav && (nav.connection || nav.mozConnection || nav.webkitConnection);
    if (!conn) return true; // unsupported -> allow
    if (conn.saveData === true) return false;
    if (conn.type === 'cellular') return false;
    return true;
  }

  function createDaqUploader(opts) {
    const store = (opts && opts.store) || root.EbikeDaqStore;
    const transport = (opts && opts.transport) || createGasDaqTransport();
    const isOnlineFn = (opts && opts.isOnline) || (() => (root.navigator ? root.navigator.onLine !== false : true));
    const isRecordingFn = (opts && opts.isRecording) || (() => !!(typeof root.__ebikeIsDaqRecording === 'function' && root.__ebikeIsDaqRecording()));
    const getConfigFn = (opts && opts.getConfig) || (() => (root.EbikeSync ? root.EbikeSync.getConfig() : { url: '', token: '' }));
    const downloadFn = (opts && opts.download) || ((blob, filename) => {
      if (typeof root.triggerBlobDownload === 'function') root.triggerBlobDownload(blob, filename);
    });
    const nowFn = (opts && opts.now) || (() => Date.now());
    const rngFn = (opts && opts.rng) || Math.random;

    const _listeners = new Set();
    let _inFlight = null;
    let _timer = null;
    let _progress = {};
    let _lastError = null;
    let _state = { status: 'IDLE', nonSyncedCount: 0, pendingCount: 0, progress: {}, lastError: null, lastSyncedAt: null };

    function getUnmeteredOnly() {
      const v = safeLsGet(PREF_UNMETERED_KEY);
      if (v === null) return true; // default ON
      return v === '1' || v === 'true';
    }

    function getRetainDays() {
      const v = parseInt(safeLsGet(PREF_RETAIN_DAYS_KEY) || '', 10);
      return Number.isFinite(v) && v >= 0 ? v : 0; // Orchestrator locked 2026-12-19: remove data & row immediately once Drive confirms SYNCED
    }

    async function emit(extra) {
      let sessions = [];
      try { sessions = await store.list(); } catch (_) {}
      const nonSynced = sessions.filter((s) => s.state !== 'SYNCED');
      const pending = sessions.filter((s) => s.state === 'PENDING' || s.state === 'BACKED_UP' || s.state === 'FAILED');
      _state = Object.assign({}, _state, {
        nonSyncedCount: nonSynced.length,
        pendingCount: pending.length,
        progress: Object.assign({}, _progress),
        lastError: _lastError,
      }, extra || {});
      const snap = Object.assign({}, _state);
      _listeners.forEach((fn) => { try { fn(snap); } catch (_) {} });
      return snap;
    }

    async function runKick(reason) {
      if (_inFlight) return _inFlight;
      _inFlight = (async () => {
        if (!store) return { ok: false, skipped: 'no-store' };
        if (reason === 'app-open') {
          try { await store.recoverOrphans(null); } catch (_) {}
          try { await store.purgeSyncedSessions(); } catch (_) {}
        }
        const cfg = getConfigFn();
        if (!cfg || !cfg.url || !cfg.token) {
          await emit({ status: 'UNCONFIGURED' });
          return { ok: false, skipped: 'unconfigured' };
        }
        if (isRecordingFn()) {
          await emit({ status: 'DEFERRED_RECORDING' });
          return { ok: false, skipped: 'recording' };
        }
        if (!isOnlineFn()) {
          await emit({ status: 'OFFLINE' });
          return { ok: false, skipped: 'offline' };
        }
        if (reason !== 'manual' && !isUnmeteredAllowed(getUnmeteredOnly())) {
          await emit({ status: 'WAITING_WIFI' });
          return { ok: false, skipped: 'metered' };
        }

        const now = nowFn();
        const all = await store.list();
        const queue = all
          .filter((s) => {
            if (s.state === 'PENDING' || s.state === 'BACKED_UP') return true;
            if (s.state === 'FAILED') {
              if (s.last_error === 'CONFLICT' || s.last_error === 'AUTH' || s.last_error === 'DRIVE_FULL') {
                return reason === 'manual';
              }
              if (reason === 'manual' || reason === 'app-open') return true;
              return (s.attempts || 0) < MAX_ATTEMPTS && now >= (s.next_try_at || 0);
            }
            return false;
          })
          .sort((a, b) => (a.created_at || 0) - (b.created_at || 0));

        if (!queue.length) {
          await store.enforceRetention({ retentionDays: getRetainDays() });
          await emit({ status: 'IDLE' });
          return { ok: true, synced: 0 };
        }

        let synced = 0;
        await emit({ status: 'UPLOADING' });
        for (const s of queue) {
          const sid = s.session_id;
          try {
            if (reason === 'app-open' && s.state === 'FAILED') {
              await store.setState(sid, { attempts: 0, next_try_at: 0 });
            }
            await store.setState(sid, { state: 'UPLOADING', last_error: null });
            _progress[sid] = 0;
            await emit({ status: 'UPLOADING' });

            const initRes = await transport.init(s);
            if (initRes && initRes.exists && initRes.duplicate) {
              if (initRes.manifest_sha256 === s.sha256) {
                const doneAt = nowFn();
                await store.setState(sid, {
                  state: 'SYNCED',
                  uploaded_at: doneAt,
                  drive_file_id: initRes.drive_folder_id || null,
                  last_error: null,
                });
                if (getRetainDays() <= 0) await store.delete(sid);
                delete _progress[sid];
                synced += 1;
                await emit({ lastSyncedAt: doneAt });
                continue;
              }
              await store.setState(sid, { state: 'FAILED', last_error: 'CONFLICT' });
              _lastError = 'CONFLICT';
              delete _progress[sid];
              continue;
            }

            const remoteUploaded = new Set((initRes && initRes.uploaded_files) || []);
            const tok = (initRes && initRes.resumeToken) || sid;
            const chunks = await store.listChunks(sid);
            chunks.sort((a, b) => a.part - b.part);

            for (let i = 0; i < chunks.length; i++) {
              const c = chunks[i];
              if (!c.uploaded && !remoteUploaded.has(c.filename)) {
                const blob = await store.readPart(sid, c.part);
                const partRes = await transport.putPart(tok, c, blob, c.sha256);
                if (!partRes || !partRes.ok) {
                  throw new Error((partRes && partRes.error) || 'Part upload failed');
                }
                await store.markChunkUploaded(sid, c.part);
              } else if (!c.uploaded && remoteUploaded.has(c.filename)) {
                await store.markChunkUploaded(sid, c.part);
              }
              _progress[sid] = Math.round(((i + 1) / Math.max(1, chunks.length)) * 100);
              await emit({ status: 'UPLOADING' });
            }

            const commitRes = await transport.commit(tok, s);
            if (
              !commitRes ||
              commitRes.manifest_sha256 !== s.sha256 ||
              Number(commitRes.bytes) !== Number(s.bytes)
            ) {
              throw new Error('COMMIT_HASH_MISMATCH');
            }
            const doneAt = nowFn();
            await store.setState(sid, {
              state: 'SYNCED',
              uploaded_at: doneAt,
              drive_file_id: commitRes.drive_folder_id || null,
              last_error: null,
            });
            if (getRetainDays() <= 0) await store.delete(sid);
            delete _progress[sid];
            synced += 1;
            _lastError = null;
            await emit({ lastSyncedAt: doneAt });
          } catch (err) {
            delete _progress[sid];
            const code = (err && err.code) || '';
            const msg = code || (err && err.message ? err.message : String(err));
            const attempts = (s.attempts || 0) + 1;
            const delay = computeBackoffMs(attempts, rngFn);
            await store.setState(sid, {
              state: 'FAILED',
              attempts,
              next_try_at: nowFn() + delay,
              last_error: msg,
            });
            _lastError = msg;
            if (code === 'AUTH' || code === 'DRIVE_FULL') {
              await emit({ status: code });
              return { ok: false, synced, error: msg };
            }
          }
        }

        await store.enforceRetention({ retentionDays: getRetainDays() });
        await emit({ status: 'IDLE' });
        return { ok: true, synced };
      })();

      try {
        if (root.navigator && root.navigator.locks && typeof root.navigator.locks.request === 'function') {
          return await root.navigator.locks.request('daq-sync', { ifAvailable: true }, (lock) => {
            if (!lock) return { ok: false, skipped: 'locked' };
            return _inFlight;
          });
        }
        return await _inFlight;
      } finally {
        _inFlight = null;
      }
    }

    async function requestBgSync() {
      try {
        const sw = root.navigator && root.navigator.serviceWorker;
        if (sw && typeof sw.getRegistration === 'function') {
          const reg = await sw.getRegistration();
          if (reg && reg.sync && typeof reg.sync.register === 'function') {
            await reg.sync.register(SYNC_TAG);
          }
        }
      } catch (_) {}
    }

    return {
      SYNC_TAG,
      computeBackoffMs,
      getUnmeteredOnly,
      setUnmeteredOnly(val) {
        safeLsSet(PREF_UNMETERED_KEY, val ? '1' : '0');
      },
      getRetainDays,
      setRetainDays(days) {
        const n = Math.max(0, Math.min(365, parseInt(days, 10) || 0));
        safeLsSet(PREF_RETAIN_DAYS_KEY, String(n));
      },
      getState() { return Object.assign({}, _state); },
      subscribe(fn) {
        if (typeof fn === 'function') _listeners.add(fn);
        return () => _listeners.delete(fn);
      },
      async refresh() { return emit(); },
      async kick(reason) {
        if (reason === 'finalize') requestBgSync().catch(() => {});
        return runKick(reason || 'manual');
      },
      async retry(sessionId) {
        await store.setState(sessionId, { state: 'PENDING', attempts: 0, next_try_at: 0, last_error: null });
        return runKick('manual');
      },
      async backupDownload(sessionId) {
        const s = await store.get(sessionId);
        if (!s || s.local_deleted) throw new Error('No local payload to download');
        const chunks = await store.listChunks(sessionId);
        chunks.sort((a, b) => a.part - b.part);
        for (const c of chunks) {
          const blob = await store.readPart(sessionId, c.part);
          downloadFn(blob, c.filename);
        }
        const nextState = s.state === 'SYNCED' ? 'SYNCED' : 'BACKED_UP';
        await store.setState(sessionId, { state: nextState, backed_up_at: nowFn() });
        await emit();
        return true;
      },
      start() {
        if (root.addEventListener) {
          root.addEventListener('online', () => { runKick('online'); });
        }
        if (root.document && root.document.addEventListener) {
          root.document.addEventListener('visibilitychange', () => {
            if (root.document.visibilityState === 'visible') runKick('visible');
          });
        }
        if (!_timer && typeof root.setInterval === 'function') {
          _timer = root.setInterval(() => {
            if (!root.document || root.document.visibilityState === 'visible') {
              runKick('periodic');
            }
          }, 60000);
        }
        return runKick('app-open');
      },
      stop() {
        if (_timer && typeof root.clearInterval === 'function') {
          root.clearInterval(_timer);
          _timer = null;
        }
      },
    };
  }

  root.createGasDaqTransport = createGasDaqTransport;
  root.createDaqUploader = createDaqUploader;
  root.computeDaqBackoffMs = computeBackoffMs;
  root.EbikeDaqSync = createDaqUploader({});
})(typeof window !== 'undefined' ? window : self);
