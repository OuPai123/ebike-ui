(function (root) {
  'use strict';

  const OPFS_ROOT_DIR = 'daq';
  const SYNCED_RETENTION_DAYS_DEFAULT = 7;
  const TOMBSTONE_RETENTION_DAYS = 90;
  const STORAGE_PRESSURE_RATIO = 0.8;

  function pad2(n) { return String(n).padStart(2, '0'); }
  function pad3(n) { return String(n).padStart(3, '0'); }

  function formatUtcIsoCompact(d) {
    const dt = d instanceof Date ? d : new Date(d || Date.now());
    return (
      dt.getUTCFullYear() +
      pad2(dt.getUTCMonth() + 1) +
      pad2(dt.getUTCDate()) +
      'T' +
      pad2(dt.getUTCHours()) +
      pad2(dt.getUTCMinutes()) +
      pad2(dt.getUTCSeconds()) +
      'Z'
    );
  }

  function randomHex4() {
    if (root.crypto && typeof root.crypto.getRandomValues === 'function') {
      const b = new Uint8Array(2);
      root.crypto.getRandomValues(b);
      return Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
    }
    return Math.floor(Math.random() * 0xffff).toString(16).padStart(4, '0');
  }

  function makeSessionId(startedAt) {
    return 'ebike_daq_' + formatUtcIsoCompact(startedAt || Date.now()) + '_' + randomHex4();
  }

  function makePartFilename(sessionId, partNum, partStartedAt, ext) {
    const cleanExt = String(ext || 'bin.gz').replace(/^\.+/, '');
    return (
      sessionId +
      '_p' +
      pad3(partNum) +
      '_' +
      formatUtcIsoCompact(partStartedAt || Date.now()) +
      '.' +
      cleanExt
    );
  }

  function bytesToHex(buf) {
    const u8 = buf instanceof Uint8Array ? buf : new Uint8Array(buf);
    let out = '';
    for (let i = 0; i < u8.length; i++) {
      out += u8[i].toString(16).padStart(2, '0');
    }
    return out;
  }

  async function sha256Hex(data) {
    const cryptoObj = root.crypto;
    if (!cryptoObj || !cryptoObj.subtle || typeof cryptoObj.subtle.digest !== 'function') {
      throw new Error('WebCrypto SHA-256 unavailable');
    }
    let ab;
    if (data && typeof data.arrayBuffer === 'function') {
      ab = await data.arrayBuffer();
    } else if (data instanceof ArrayBuffer) {
      ab = data;
    } else if (ArrayBuffer.isView(data)) {
      ab = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
    } else if (typeof data === 'string') {
      ab = new TextEncoder().encode(data).buffer;
    } else {
      throw new Error('Unsupported hash input');
    }
    const digest = await cryptoObj.subtle.digest('SHA-256', ab);
    return bytesToHex(digest);
  }

  async function computeManifestSha256(partHashes) {
    const joined = (partHashes || []).map((h) => String(h || '').toLowerCase()).join('\n');
    return sha256Hex(joined);
  }

  async function getOpfsDir(sessionId, create) {
    const nav = root.navigator;
    if (!nav || !nav.storage || typeof nav.storage.getDirectory !== 'function') {
      return null;
    }
    const rootDir = await nav.storage.getDirectory();
    const daqDir = await rootDir.getDirectoryHandle(OPFS_ROOT_DIR, { create: !!create });
    if (!sessionId) return daqDir;
    return daqDir.getDirectoryHandle(sessionId, { create: !!create });
  }

  async function writeOpfsPart(sessionId, filename, blob) {
    const dir = await getOpfsDir(sessionId, true);
    if (!dir) return false;
    const fh = await dir.getFileHandle(filename, { create: true });
    if (typeof fh.createWritable === 'function') {
      const ws = await fh.createWritable();
      await ws.write(blob);
      await ws.close();
      return true;
    }
    return false;
  }

  async function readOpfsPart(sessionId, filename) {
    const dir = await getOpfsDir(sessionId, false);
    if (!dir) return null;
    const fh = await dir.getFileHandle(filename, { create: false });
    return fh.getFile();
  }

  async function deleteOpfsSession(sessionId) {
    try {
      const daqDir = await getOpfsDir(null, false);
      if (daqDir && typeof daqDir.removeEntry === 'function') {
        await daqDir.removeEntry(sessionId, { recursive: true });
      }
    } catch (_) {}
  }

  function createDaqStore(deps) {
    const dbApi = (deps && deps.db) || root.EbikeDB;
    const useOpfs = !(deps && deps.forceIdb);
    const hasher = (deps && deps.sha256Hex) || sha256Hex;
    const nowFn = (deps && deps.now) || (() => Date.now());
    const opfsOps = (deps && deps.opfs) || {
      write: writeOpfsPart,
      read: readOpfsPart,
      removeSession: deleteOpfsSession,
      available: () => !!(useOpfs && root.navigator && root.navigator.storage && typeof root.navigator.storage.getDirectory === 'function'),
    };

    return {
      makeSessionId,
      makePartFilename,
      formatUtcIsoCompact,
      sha256Hex: hasher,
      computeManifestSha256: async (hashes) => {
        const joined = (hashes || []).map((h) => String(h || '').toLowerCase()).join('\n');
        return hasher(joined);
      },

      async requestPersist() {
        try {
          if (root.navigator && root.navigator.storage && typeof root.navigator.storage.persist === 'function') {
            return await root.navigator.storage.persist();
          }
        } catch (_) {}
        return false;
      },

      async createSession(opts) {
        const startedAt = (opts && opts.started_at) || nowFn();
        const sid = (opts && opts.session_id) || makeSessionId(startedAt);
        const session = {
          session_id: sid,
          started_at: startedAt,
          fmt: (opts && opts.fmt) || 'bin',
          gz: opts && typeof opts.gz === 'boolean' ? opts.gz : true,
          parts: 0,
          bytes: 0,
          frames: 0,
          sha256: null,
          state: 'RECORDING',
          attempts: 0,
          next_try_at: 0,
          last_error: null,
          created_at: startedAt,
          uploaded_at: null,
          drive_file_id: null,
          backed_up_at: null,
          local_deleted: false,
          recovered: false,
          part_list: [],
        };
        await dbApi.putDaqSession(session);
        return session;
      },

      async appendChunk(sessionId, partNum, data, meta) {
        const session = await dbApi.getDaqSession(sessionId);
        if (!session) throw new Error('Unknown DAQ session: ' + sessionId);
        const partStartedAt = (meta && meta.started_at) || nowFn();
        const ext = (meta && meta.ext) || (session.fmt === 'csv' ? 'csv' : (session.gz ? 'bin.gz' : 'bin'));
        const filename = (meta && meta.filename) || makePartFilename(sessionId, partNum, partStartedAt, ext);
        const frames = (meta && Number(meta.frames)) || 0;
        const blob = data && typeof data.arrayBuffer === 'function' ? data : new Blob([data]);
        const sha = await hasher(blob);
        const bytes = blob.size;

        let storage = 'idb';
        if (opfsOps.available()) {
          try {
            const ok = await opfsOps.write(sessionId, filename, blob);
            if (ok) storage = 'opfs';
          } catch (_) {
            storage = 'idb';
          }
        }
        const chunkRec = {
          session_id: sessionId,
          part: partNum,
          filename,
          started_at: partStartedAt,
          bytes,
          frames,
          sha256: sha,
          uploaded: false,
          storage,
          blob: storage === 'idb' ? blob : null,
        };
        await dbApi.putDaqChunk(chunkRec);

        const list = Array.isArray(session.part_list) ? session.part_list.filter((p) => p.part !== partNum) : [];
        list.push({ part: partNum, filename, bytes, frames, sha256: sha, started_at: partStartedAt });
        list.sort((a, b) => a.part - b.part);
        session.part_list = list;
        session.parts = list.length;
        session.bytes = list.reduce((acc, p) => acc + (p.bytes || 0), 0);
        session.frames = list.reduce((acc, p) => acc + (p.frames || 0), 0);
        await dbApi.putDaqSession(session);
        return chunkRec;
      },

      async finalize(sessionId, opts) {
        const session = await dbApi.getDaqSession(sessionId);
        if (!session) throw new Error('Unknown DAQ session: ' + sessionId);
        const chunks = await dbApi.listDaqChunks(sessionId);
        if (!chunks.length) {
          await dbApi.deleteDaqSession(sessionId);
          return null;
        }
        chunks.sort((a, b) => a.part - b.part);
        const hashes = chunks.map((c) => c.sha256);
        const manifestSha = await this.computeManifestSha256(hashes);
        session.part_list = chunks.map((c) => ({
          part: c.part,
          filename: c.filename,
          bytes: c.bytes,
          frames: c.frames || 0,
          sha256: c.sha256,
          started_at: c.started_at || session.started_at,
        }));
        session.parts = chunks.length;
        session.bytes = chunks.reduce((acc, c) => acc + (c.bytes || 0), 0);
        session.frames = chunks.reduce((acc, c) => acc + (c.frames || 0), 0);
        session.sha256 = manifestSha;
        session.state = 'PENDING';
        session.next_try_at = 0;
        session.last_error = null;
        if (opts && opts.recovered) session.recovered = true;
        await dbApi.putDaqSession(session);
        return session;
      },

      async recoverOrphans(activeSessionId) {
        const all = await dbApi.listDaqSessions();
        const recovered = [];
        for (const s of all) {
          if (s.session_id === activeSessionId) continue;
          if (s.state === 'RECORDING') {
            const fin = await this.finalize(s.session_id, { recovered: true });
            if (fin) recovered.push(fin);
          } else if (s.state === 'UPLOADING') {
            s.state = 'PENDING';
            s.next_try_at = 0;
            await dbApi.putDaqSession(s);
            recovered.push(s);
          }
        }
        return recovered;
      },

      async list() {
        return dbApi.listDaqSessions();
      },

      async get(sessionId) {
        return dbApi.getDaqSession(sessionId);
      },

      async listChunks(sessionId) {
        return dbApi.listDaqChunks(sessionId);
      },

      async readPart(sessionId, partNum) {
        const chunk = await dbApi.getDaqChunk(sessionId, partNum);
        if (!chunk) throw new Error('Chunk missing: ' + sessionId + '#' + partNum);
        if (chunk.storage === 'opfs') {
          const file = await opfsOps.read(sessionId, chunk.filename);
          if (file) return file;
        }
        if (chunk.blob) return chunk.blob;
        throw new Error('Chunk payload missing: ' + sessionId + '#' + partNum);
      },

      async markChunkUploaded(sessionId, partNum) {
        const chunk = await dbApi.getDaqChunk(sessionId, partNum);
        if (!chunk) return false;
        chunk.uploaded = true;
        await dbApi.putDaqChunk(chunk);
        return true;
      },

      async setState(sessionId, patch) {
        const s = await dbApi.getDaqSession(sessionId);
        if (!s) return null;
        Object.assign(s, patch || {});
        await dbApi.putDaqSession(s);
        return s;
      },

      async deleteLocalPayload(sessionId) {
        await opfsOps.removeSession(sessionId);
        await dbApi.deleteDaqChunksForSession(sessionId);
        const s = await dbApi.getDaqSession(sessionId);
        if (s) {
          s.local_deleted = true;
          await dbApi.putDaqSession(s);
        }
        return true;
      },

      async delete(sessionId) {
        await opfsOps.removeSession(sessionId);
        await dbApi.deleteDaqChunksForSession(sessionId);
        await dbApi.deleteDaqSession(sessionId);
        return true;
      },

      async usage() {
        try {
          if (root.navigator && root.navigator.storage && typeof root.navigator.storage.estimate === 'function') {
            const est = await root.navigator.storage.estimate();
            return { used: Number(est.usage || 0), quota: Number(est.quota || 0) };
          }
        } catch (_) {}
        return { used: 0, quota: 0 };
      },

      async purgeSyncedSessions() {
        const all = await this.list();
        const removed = [];
        for (const s of all) {
          if (s.state === 'SYNCED') {
            await this.delete(s.session_id);
            removed.push(s.session_id);
          }
        }
        return removed;
      },

      async enforceRetention(opts) {
        const retainDays = (opts && typeof opts.retentionDays === 'number')
          ? opts.retentionDays
          : 0;
        if (retainDays <= 0) {
          return this.purgeSyncedSessions();
        }
        const now = nowFn();
        const retainMs = retainDays * 86400000;
        const tombMs = TOMBSTONE_RETENTION_DAYS * 86400000;
        const est = (opts && opts.usage) || (await this.usage());
        const underPressure = est.quota > 0 && (est.used / est.quota) > STORAGE_PRESSURE_RATIO;

        const all = await this.list();
        const synced = all
          .filter((s) => s.state === 'SYNCED' && !s.local_deleted)
          .sort((a, b) => (a.uploaded_at || 0) - (b.uploaded_at || 0));

        const deletedIds = [];
        for (const s of synced) {
          const ageMs = now - (s.uploaded_at || s.created_at || now);
          if (ageMs >= retainMs || underPressure) {
            await this.deleteLocalPayload(s.session_id);
            deletedIds.push(s.session_id);
          }
        }
        for (const s of all) {
          if (s.state === 'SYNCED' && s.local_deleted) {
            const ageMs = now - (s.uploaded_at || s.created_at || now);
            if (ageMs >= tombMs) {
              await dbApi.deleteDaqSession(s.session_id);
            }
          }
        }
        return deletedIds;
      },
    };
  }

  root.createDaqStore = createDaqStore;
  root.EbikeDaqStore = createDaqStore({});
})(typeof window !== 'undefined' ? window : self);
