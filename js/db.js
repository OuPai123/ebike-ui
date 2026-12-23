(function (root) {
  'use strict';

  const DB_NAME = 'EbikeTelemetryDB';
  const DB_VERSION = 2;
  const STORE_TRIPS = 'trips';
  const STORE_LOGS = 'telemetry_logs';
  const STORE_DAQ_SESSIONS = 'daq_sessions';
  const STORE_DAQ_CHUNKS = 'daq_chunks';
  const MAX_DT_MS = 2000;
  const DRAFT_FLUSH_MS = 10000;

  let _dbPromise = null;

  function openDB() {
    if (_dbPromise) return _dbPromise;
    _dbPromise = new Promise((resolve, reject) => {
      if (!root.indexedDB) {
        reject(new Error('IndexedDB unavailable'));
        return;
      }
      const req = root.indexedDB.open(DB_NAME, DB_VERSION);
      req.onupgradeneeded = (ev) => {
        const db = ev.target.result;
        if (!db.objectStoreNames.contains(STORE_TRIPS)) {
          const tripStore = db.createObjectStore(STORE_TRIPS, { keyPath: 'trip_id' });
          tripStore.createIndex('idx_time', 'start_time', { unique: false });
          tripStore.createIndex('idx_sync', 'sync_status', { unique: false });
        }
        if (!db.objectStoreNames.contains(STORE_LOGS)) {
          const logStore = db.createObjectStore(STORE_LOGS, { keyPath: 'log_id', autoIncrement: true });
          logStore.createIndex('idx_trip_id', 'trip_id', { unique: false });
          logStore.createIndex('idx_ts', 'ts', { unique: false });
        }
        if (!db.objectStoreNames.contains(STORE_DAQ_SESSIONS)) {
          const ds = db.createObjectStore(STORE_DAQ_SESSIONS, { keyPath: 'session_id' });
          ds.createIndex('idx_state', 'state', { unique: false });
          ds.createIndex('idx_next_try', 'next_try_at', { unique: false });
        }
        if (!db.objectStoreNames.contains(STORE_DAQ_CHUNKS)) {
          const dc = db.createObjectStore(STORE_DAQ_CHUNKS, { keyPath: ['session_id', 'part'] });
          dc.createIndex('idx_chunk_sid', 'session_id', { unique: false });
        }
      };
      req.onsuccess = () => {
        const db = req.result;
        db.onversionchange = () => {
          db.close();
          _dbPromise = null;
        };
        resolve(db);
      };
      req.onerror = () => {
        _dbPromise = null;
        reject(req.error || new Error('IndexedDB open failed'));
      };
    });
    return _dbPromise;
  }

  function reqToPromise(req) {
    return new Promise((resolve, reject) => {
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error);
    });
  }

  async function withStore(storeNames, mode, fn) {
    const db = await openDB();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(storeNames, mode);
      let out;
      tx.oncomplete = () => resolve(out);
      tx.onerror = () => reject(tx.error || new Error('IDB transaction error'));
      tx.onabort = () => reject(tx.error || new Error('IDB transaction aborted'));
      try {
        out = fn(tx);
        if (out && typeof out.then === 'function') {
          out.then((v) => { out = v; }).catch(reject);
        }
      } catch (err) {
        reject(err);
      }
    });
  }

  const EbikeDB = {
    DB_NAME,
    DB_VERSION,

    async init() {
      await openDB();
      return this;
    },

    async putDaqSession(session) {
      if (!session || !session.session_id) throw new Error('Invalid DAQ session');
      await withStore([STORE_DAQ_SESSIONS], 'readwrite', (tx) => {
        tx.objectStore(STORE_DAQ_SESSIONS).put(session);
      });
      return session;
    },

    async getDaqSession(sessionId) {
      const db = await openDB();
      const tx = db.transaction([STORE_DAQ_SESSIONS], 'readonly');
      return reqToPromise(tx.objectStore(STORE_DAQ_SESSIONS).get(sessionId));
    },

    async listDaqSessions() {
      const db = await openDB();
      const tx = db.transaction([STORE_DAQ_SESSIONS], 'readonly');
      const all = await reqToPromise(tx.objectStore(STORE_DAQ_SESSIONS).getAll());
      all.sort((a, b) => (b.created_at || 0) - (a.created_at || 0));
      return all;
    },

    async deleteDaqSession(sessionId) {
      await withStore([STORE_DAQ_SESSIONS], 'readwrite', (tx) => {
        tx.objectStore(STORE_DAQ_SESSIONS).delete(sessionId);
      });
      return true;
    },

    async putDaqChunk(chunk) {
      if (!chunk || !chunk.session_id || typeof chunk.part !== 'number') {
        throw new Error('Invalid DAQ chunk');
      }
      await withStore([STORE_DAQ_CHUNKS], 'readwrite', (tx) => {
        tx.objectStore(STORE_DAQ_CHUNKS).put(chunk);
      });
      return chunk;
    },

    async getDaqChunk(sessionId, part) {
      const db = await openDB();
      const tx = db.transaction([STORE_DAQ_CHUNKS], 'readonly');
      return reqToPromise(tx.objectStore(STORE_DAQ_CHUNKS).get([sessionId, part]));
    },

    async listDaqChunks(sessionId) {
      const db = await openDB();
      const tx = db.transaction([STORE_DAQ_CHUNKS], 'readonly');
      const idx = tx.objectStore(STORE_DAQ_CHUNKS).index('idx_chunk_sid');
      const rows = await reqToPromise(idx.getAll(root.IDBKeyRange ? root.IDBKeyRange.only(sessionId) : sessionId));
      rows.sort((a, b) => (a.part || 0) - (b.part || 0));
      return rows;
    },

    async deleteDaqChunksForSession(sessionId) {
      const db = await openDB();
      return new Promise((resolve, reject) => {
        const tx = db.transaction([STORE_DAQ_CHUNKS], 'readwrite');
        const store = tx.objectStore(STORE_DAQ_CHUNKS);
        const idx = store.index('idx_chunk_sid');
        const req = idx.openCursor(root.IDBKeyRange ? root.IDBKeyRange.only(sessionId) : sessionId);
        req.onsuccess = (ev) => {
          const cursor = ev.target.result;
          if (cursor) {
            cursor.delete();
            cursor.continue();
          }
        };
        tx.oncomplete = () => resolve(true);
        tx.onerror = () => reject(tx.error);
      });
    },

    async putTrip(trip) {
      if (!trip || !trip.trip_id) throw new Error('Invalid trip');
      const rec = Object.assign({
        start_time: Date.now(),
        end_time: null,
        distance_km: 0,
        avg_speed_kmh: 0,
        max_speed_kmh: 0,
        energy_used_wh: 0,
        kers_regen_wh: 0,
        start_voltage: 0,
        end_voltage: 0,
        sync_status: 0,
        synced_at: null,
      }, trip);
      await withStore([STORE_TRIPS], 'readwrite', (tx) => {
        tx.objectStore(STORE_TRIPS).put(rec);
      });
      return rec;
    },

    async getTrip(tripId) {
      const db = await openDB();
      const tx = db.transaction([STORE_TRIPS], 'readonly');
      return reqToPromise(tx.objectStore(STORE_TRIPS).get(tripId));
    },

    async listTrips(limit = 50) {
      const db = await openDB();
      const tx = db.transaction([STORE_TRIPS], 'readonly');
      const all = await reqToPromise(tx.objectStore(STORE_TRIPS).getAll());
      all.sort((a, b) => (b.start_time || 0) - (a.start_time || 0));
      return limit > 0 ? all.slice(0, limit) : all;
    },

    async getPendingTrips() {
      const db = await openDB();
      const tx = db.transaction([STORE_TRIPS], 'readonly');
      const idx = tx.objectStore(STORE_TRIPS).index('idx_sync');
      const rows = await reqToPromise(idx.getAll(root.IDBKeyRange ? root.IDBKeyRange.only(0) : 0));
      return rows.filter((t) => t.end_time !== null && t.end_time !== undefined);
    },

    async markTripSynced(tripId, syncedAt = Date.now()) {
      const db = await openDB();
      return new Promise((resolve, reject) => {
        const tx = db.transaction([STORE_TRIPS], 'readwrite');
        const store = tx.objectStore(STORE_TRIPS);
        const g = store.get(tripId);
        g.onsuccess = () => {
          const trip = g.result;
          if (trip) {
            trip.sync_status = 1;
            trip.synced_at = syncedAt;
            store.put(trip);
          }
        };
        tx.oncomplete = () => resolve(true);
        tx.onerror = () => reject(tx.error);
      });
    },

    async addLog(row) {
      if (!row || !row.trip_id) throw new Error('Invalid telemetry log row');
      const rec = {
        trip_id: row.trip_id,
        ts: Number(row.ts) || Date.now(),
        v_bat: Number(row.v_bat) || 0,
        i_front: Number(row.i_front) || 0,
        i_rear: Number(row.i_rear) || 0,
        speed: Number(row.speed) || 0,
        pitch_deg: Number(row.pitch_deg) || 0,
      };
      return withStore([STORE_LOGS], 'readwrite', (tx) => reqToPromise(tx.objectStore(STORE_LOGS).add(rec)));
    },

    async getLogsForTrip(tripId) {
      const db = await openDB();
      const tx = db.transaction([STORE_LOGS], 'readonly');
      const idx = tx.objectStore(STORE_LOGS).index('idx_trip_id');
      return reqToPromise(idx.getAll(root.IDBKeyRange ? root.IDBKeyRange.only(tripId) : tripId));
    },

    async recoverOrphanDrafts() {
      const trips = await this.listTrips(0);
      const orphans = trips.filter((t) => t.end_time === null || t.end_time === undefined);
      for (const trip of orphans) {
        const logs = await this.getLogsForTrip(trip.trip_id);
        let endTs = trip.start_time || Date.now();
        let endV = trip.end_voltage || trip.start_voltage || 0;
        if (logs.length > 0) {
          logs.sort((a, b) => (a.ts || 0) - (b.ts || 0));
          const last = logs[logs.length - 1];
          endTs = Math.max(endTs, last.ts || endTs);
          endV = last.v_bat || endV;
        }
        trip.end_time = endTs;
        trip.end_voltage = Number(endV.toFixed(2));
        trip.sync_status = 0;
        await this.putTrip(trip);
      }
      return orphans.length;
    },

    async pruneSyncedLogsOlderThan(days = 30) {
      const cutoff = Date.now() - Math.max(1, Number(days) || 30) * 86400 * 1000;
      const trips = await this.listTrips(0);
      const syncedIds = new Set(
        trips.filter((t) => t.sync_status === 1 && t.end_time !== null && t.end_time !== undefined)
          .map((t) => t.trip_id)
      );
      if (syncedIds.size === 0) return 0;

      const db = await openDB();
      return new Promise((resolve, reject) => {
        let deleted = 0;
        const tx = db.transaction([STORE_LOGS], 'readwrite');
        const idx = tx.objectStore(STORE_LOGS).index('idx_ts');
        const range = root.IDBKeyRange ? root.IDBKeyRange.upperBound(cutoff, true) : undefined;
        const curReq = idx.openCursor(range);
        curReq.onsuccess = (ev) => {
          const cur = ev.target.result;
          if (!cur) return;
          if (syncedIds.has(cur.value.trip_id)) {
            cur.delete();
            deleted++;
          }
          cur.continue();
        };
        tx.oncomplete = () => resolve(deleted);
        tx.onerror = () => reject(tx.error);
      });
    },

    async clearAll() {
      await withStore([STORE_TRIPS, STORE_LOGS], 'readwrite', (tx) => {
        tx.objectStore(STORE_TRIPS).clear();
        tx.objectStore(STORE_LOGS).clear();
      });
    },
  };

  function makeUuidV4() {
    if (root.crypto && typeof root.crypto.randomUUID === 'function') {
      return root.crypto.randomUUID();
    }
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
      const r = (Math.random() * 16) | 0;
      const v = c === 'x' ? r : (r & 0x3) | 0x8;
      return v.toString(16);
    });
  }

  const _listeners = new Set();
  const _rec = {
    status: 'IDLE',
    connected: false,
    source: '',
    graceMs: 60000,
    graceTimer: null,
    trip: null,
    lastSampleMs: 0,
    lastDraftSaveMs: 0,
    activeMs: 0,
    bucketSec: -1,
    bucket: null,
    writeQueue: Promise.resolve(),
  };

  function emitState() {
    const snap = EbikeTripRecorder.getState();
    _listeners.forEach((fn) => {
      try { fn(snap); } catch (_) {}
    });
  }

  function enqueueWrite(taskFn) {
    _rec.writeQueue = _rec.writeQueue.then(taskFn).catch(() => {});
    return _rec.writeQueue;
  }

  function flushBucket() {
    if (!_rec.bucket || _rec.bucket.count === 0 || !_rec.trip) return Promise.resolve();
    const b = _rec.bucket;
    const c = b.count;
    const row = {
      trip_id: _rec.trip.trip_id,
      ts: b.lastTs,
      v_bat: Number((b.vSum / c).toFixed(2)),
      i_front: Number((b.iFSum / c).toFixed(2)),
      i_rear: Number((b.iRSum / c).toFixed(2)),
      speed: Number((b.spdSum / c).toFixed(2)),
      pitch_deg: Number((b.pitchSum / c).toFixed(2)),
    };
    _rec.bucket = null;
    return enqueueWrite(() => EbikeDB.addLog(row));
  }

  function snapshotTrip(trip, endTs) {
    const t = Object.assign({}, trip);
    t.distance_km = Number((t.distance_km || 0).toFixed(4));
    t.max_speed_kmh = Number((t.max_speed_kmh || 0).toFixed(2));
    t.avg_speed_kmh = _rec.activeMs > 0
      ? Number(((t.distance_km) / (_rec.activeMs / 3600000)).toFixed(2))
      : 0;
    t.energy_used_wh = Number((t.energy_used_wh || 0).toFixed(3));
    t.kers_regen_wh = Number((t.kers_regen_wh || 0).toFixed(3));
    t.start_voltage = Number((t.start_voltage || 0).toFixed(2));
    t.end_voltage = Number((t.end_voltage || 0).toFixed(2));
    if (endTs !== undefined) t.end_time = endTs;
    return t;
  }

  const EbikeTripRecorder = {
    subscribe(fn) {
      if (typeof fn === 'function') _listeners.add(fn);
      return () => _listeners.delete(fn);
    },

    getState() {
      return {
        status: _rec.status,
        connected: _rec.connected,
        source: _rec.source,
        tripId: _rec.trip ? _rec.trip.trip_id : null,
        trip: _rec.trip ? snapshotTrip(_rec.trip, _rec.trip.end_time) : null,
      };
    },

    setGraceMsForTest(ms) {
      _rec.graceMs = Math.max(10, Number(ms) || 60000);
    },

    reset() {
      if (_rec.graceTimer) {
        clearTimeout(_rec.graceTimer);
        _rec.graceTimer = null;
      }
      _rec.status = 'IDLE';
      _rec.connected = false;
      _rec.source = '';
      _rec.trip = null;
      _rec.lastSampleMs = 0;
      _rec.lastDraftSaveMs = 0;
      _rec.activeMs = 0;
      _rec.bucketSec = -1;
      _rec.bucket = null;
      emitState();
    },

    setConnectionState(connected, source = '') {
      _rec.connected = Boolean(connected);
      _rec.source = source || _rec.source;
      if (_rec.connected) {
        if (_rec.graceTimer) {
          clearTimeout(_rec.graceTimer);
          _rec.graceTimer = null;
        }
        if (_rec.status === 'DISCONNECT_GRACE_60S' && _rec.trip) {
          _rec.status = 'RECORDING';
          emitState();
        }
      } else {
        if (_rec.status === 'RECORDING' && _rec.trip) {
          _rec.status = 'DISCONNECT_GRACE_60S';
          emitState();
          if (_rec.graceTimer) clearTimeout(_rec.graceTimer);
          _rec.graceTimer = setTimeout(() => {
            _rec.graceTimer = null;
            if (!_rec.connected && _rec.status === 'DISCONNECT_GRACE_60S') {
              this.finalizeTrip();
            }
          }, _rec.graceMs);
        }
      }
    },

    async onTelemetry(sample, nowMs = Date.now()) {
      if (!_rec.connected || !sample) return null;
      const vbatV = Math.max(0, (Number(sample.vbat_mv) || 0) / 1000);
      const speedKmh = Math.max(0, Number(sample.speed_kmh) || 0);
      const iFA = (Number(sample.i_front_cA) || 0) / 100;
      const iRA = (Number(sample.i_rear_cA) || 0) / 100;
      const pitchDeg = Number(sample.pitch_deg) || 0;

      if (_rec.status === 'IDLE' || !_rec.trip) {
        _rec.trip = {
          trip_id: makeUuidV4(),
          start_time: nowMs,
          end_time: null,
          distance_km: 0,
          avg_speed_kmh: 0,
          max_speed_kmh: speedKmh,
          energy_used_wh: 0,
          kers_regen_wh: 0,
          start_voltage: vbatV,
          end_voltage: vbatV,
          sync_status: 0,
          synced_at: null,
        };
        _rec.status = 'RECORDING';
        _rec.lastSampleMs = nowMs;
        _rec.lastDraftSaveMs = nowMs;
        _rec.activeMs = 0;
        _rec.bucketSec = -1;
        _rec.bucket = null;
        const draft0 = snapshotTrip(_rec.trip, null);
        enqueueWrite(() => EbikeDB.putTrip(draft0));
        emitState();
      }

      const dtMs = nowMs - _rec.lastSampleMs;
      if (dtMs > 0 && dtMs <= MAX_DT_MS) {
        const dtHr = dtMs / 3600000;
        const pW = vbatV * (iFA + iRA);
        _rec.trip.distance_km += speedKmh * dtHr;
        _rec.trip.energy_used_wh += pW * dtHr;
        if (pW < 0) _rec.trip.kers_regen_wh += Math.abs(pW) * dtHr;
        _rec.activeMs += dtMs;
      }
      _rec.lastSampleMs = nowMs;
      if (speedKmh > _rec.trip.max_speed_kmh) _rec.trip.max_speed_kmh = speedKmh;
      if (vbatV > 0) _rec.trip.end_voltage = vbatV;

      const sec = Math.floor(nowMs / 1000);
      let pendingWrite = null;
      if (_rec.bucketSec !== -1 && _rec.bucketSec !== sec) {
        pendingWrite = flushBucket();
      }
      if (!_rec.bucket) {
        _rec.bucketSec = sec;
        _rec.bucket = { vSum: 0, iFSum: 0, iRSum: 0, spdSum: 0, pitchSum: 0, count: 0, lastTs: nowMs };
      }
      const b = _rec.bucket;
      b.vSum += vbatV;
      b.iFSum += iFA;
      b.iRSum += iRA;
      b.spdSum += speedKmh;
      b.pitchSum += pitchDeg;
      b.count += 1;
      b.lastTs = nowMs;

      if (nowMs - _rec.lastDraftSaveMs >= DRAFT_FLUSH_MS) {
        _rec.lastDraftSaveMs = nowMs;
        const draft = snapshotTrip(_rec.trip, null);
        pendingWrite = enqueueWrite(() => EbikeDB.putTrip(draft));
      }

      emitState();
      return pendingWrite;
    },

    async finalizeTrip() {
      if (!_rec.trip) return null;
      if (_rec.graceTimer) {
        clearTimeout(_rec.graceTimer);
        _rec.graceTimer = null;
      }
      _rec.status = 'FINALIZING';
      emitState();
      await flushBucket();
      const finished = snapshotTrip(_rec.trip, _rec.lastSampleMs || Date.now());
      finished.sync_status = 0;
      await enqueueWrite(() => EbikeDB.putTrip(finished));
      _rec.trip = null;
      _rec.status = 'IDLE';
      _rec.bucketSec = -1;
      _rec.bucket = null;
      emitState();
      if (root.EbikeSync && typeof root.EbikeSync.syncPending === 'function') {
        root.EbikeSync.syncPending('trip-end');
      }
      return finished;
    },
  };

  root.EbikeDB = EbikeDB;
  root.EbikeTripRecorder = EbikeTripRecorder;
})(typeof window !== 'undefined' ? window : self);
