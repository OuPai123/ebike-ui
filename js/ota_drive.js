(function (root) {
  'use strict';

  const DEFAULT_CHUNK_BYTES = 262144; // 256 KB per GAS call
  const MIN_SAFE_VBAT_V = 40.0;

  const FRIENDLY_ERRORS = {
    INVALID_ACTION_OR_TRIP: 'Drive OTA not enabled — redeploy Code.gs as a new Web App version.',
    OTA_FOLDER_MISSING: 'No Ebike_Telemetry_Data/OTA/ folder in Drive yet.',
    OTA_MANIFEST_MISSING: 'No manifest.json found in Drive OTA/ yet.',
    UNAUTHORIZED: 'API Token rejected — check Setup credentials.',
    NOT_IN_MANIFEST: 'Firmware file is not allowlisted in manifest.json.',
    FILE_NOT_FOUND: 'Firmware file missing in Drive OTA/.',
    SHA256_MISMATCH: 'Checksum failed — downloaded file rejected & deleted.',
  };

  function friendlyError(msg) {
    const key = String(msg || '').trim();
    return FRIENDLY_ERRORS[key] || key || 'Unknown OTA error';
  }

  function bytesToHex(buf) {
    const u8 = buf instanceof Uint8Array ? buf : new Uint8Array(buf);
    let out = '';
    for (let i = 0; i < u8.length; i++) out += u8[i].toString(16).padStart(2, '0');
    return out;
  }

  function base64ToBytes(b64) {
    const bin = typeof root.atob === 'function' ? root.atob(b64) : Buffer.from(b64, 'base64').toString('binary');
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  }

  async function sha256Hex(u8) {
    const c = root.crypto;
    if (!c || !c.subtle || typeof c.subtle.digest !== 'function') {
      throw new Error('WebCrypto SHA-256 unavailable');
    }
    const ab = u8.buffer.slice(u8.byteOffset, u8.byteOffset + u8.byteLength);
    return bytesToHex(await c.subtle.digest('SHA-256', ab));
  }

  function normHex(v) {
    return String(v || '').toLowerCase().replace(/^0x/, '').replace(/^0+/, '') || '0';
  }

  function normalizeTargetEntry(raw, targetId) {
    if (!raw || !raw.filename || !raw.sha256) return null;
    return {
      target: targetId,
      target_id: targetId,
      filename: String(raw.filename),
      version: String(raw.version || raw.filename),
      build_serial: String(raw.build_serial || ''),
      size: Number(raw.size || raw.size_bytes || 0),
      sha256: String(raw.sha256).toLowerCase(),
      crc32: raw.crc32 ? String(raw.crc32) : '',
      esp_elf_sha32: raw.esp_elf_sha32 ? String(raw.esp_elf_sha32) : '',
    };
  }

  // Accepts manifest.json v2 ({ schema_version:2, targets:{mcu01,mcu03} }),
  // archive_firmware_release.py v1 ({ targets:{stm32,esp32} }), or legacy flat items[].
  function parseManifestToBundle(resp) {
    const m = resp && resp.manifest ? resp.manifest : null;
    if (m && m.targets && typeof m.targets === 'object') {
      const mcu01 = normalizeTargetEntry(m.targets.mcu01 || m.targets.stm32, 1);
      const mcu03 = normalizeTargetEntry(m.targets.mcu03 || m.targets.esp32, 0);
      if (mcu01 || mcu03) {
        return {
          schema_version: Number(m.schema_version || m.format_version || 2),
          bundle_id: String(m.bundle_id || m.version_display || m.semver || 'latest'),
          channel: String(m.channel || 'release'),
          can_proto_ver: Number(m.can_proto_ver || 0),
          min_pwa_ver: String(m.min_pwa_ver || ''),
          release_notes: String(m.release_notes || ''),
          targets: { mcu01, mcu03 },
        };
      }
    }
    const items = Array.isArray(resp && resp.items) ? resp.items : [];
    const mcu01Item = items.find((x) => Number(x.target) === 1);
    const mcu03Item = items.find((x) => Number(x.target) === 0);
    if (!mcu01Item && !mcu03Item) return null;
    return {
      schema_version: 1,
      bundle_id: (mcu01Item && mcu01Item.version) || (mcu03Item && mcu03Item.version) || 'latest',
      channel: 'legacy',
      can_proto_ver: 0,
      min_pwa_ver: '',
      release_notes: '',
      targets: {
        mcu01: normalizeTargetEntry(mcu01Item, 1),
        mcu03: normalizeTargetEntry(mcu03Item, 0),
      },
    };
  }

  /**
   * Smart Dual-MCU Diff: check versions first, skip MCUs already at target,
   * and ALWAYS order MCU-01 (STM32) FIRST before MCU-03 (ESP32 BLE/CAN relay).
   */
  function planDualMcuUpdate(bundle, runningVer) {
    if (!bundle || !bundle.targets) {
      return { steps: [], skipped: [], blockedReasons: ['No firmware bundle available'], upToDate: false };
    }
    const steps = [];
    const skipped = [];
    const blockedReasons = [];
    const m1 = bundle.targets.mcu01;
    const m3 = bundle.targets.mcu03;

    if (m1) {
      if (!runningVer) {
        steps.push({ target: 1, label: 'MCU-01 STM32H7', entry: m1, reason: 'Version unknown — connect to verify' });
      } else if (!runningVer.stmAlive) {
        blockedReasons.push('MCU-01 (STM32) is offline on CAN');
      } else {
        const crcMatch = m1.crc32 && runningVer.stmCrc !== undefined &&
          normHex(m1.crc32) === normHex((runningVer.stmCrc >>> 0).toString(16));
        const verMatch = m1.version && runningVer.stmVer && String(runningVer.stmVer).trim() === m1.version.trim();
        if (crcMatch || verMatch) {
          skipped.push({ target: 1, label: 'MCU-01 STM32H7', reason: 'Already latest' });
        } else {
          steps.push({ target: 1, label: 'MCU-01 STM32H7', entry: m1, reason: `${runningVer.stmVer || 'old'} → ${m1.version}` });
        }
      }
    }

    if (m3) {
      if (!runningVer) {
        steps.push({ target: 0, label: 'MCU-03 ESP32-S3', entry: m3, reason: 'Version unknown — connect to verify' });
      } else {
        const shaMatch = m3.esp_elf_sha32 && runningVer.espSha &&
          normHex(m3.esp_elf_sha32) === normHex(runningVer.espSha);
        const verMatch = m3.version && runningVer.espVer && String(runningVer.espVer).trim() === m3.version.trim();
        if (shaMatch || verMatch) {
          skipped.push({ target: 0, label: 'MCU-03 ESP32-S3', reason: 'Already latest' });
        } else {
          steps.push({ target: 0, label: 'MCU-03 ESP32-S3', entry: m3, reason: `${runningVer.espVer || 'old'} → ${m3.version}` });
        }
      }
    }

    // Strict ordering guarantee: MCU-01 (target 1) always before MCU-03 (target 0)
    steps.sort((a, b) => b.target - a.target);
    const upToDate = !!runningVer && blockedReasons.length === 0 && steps.length === 0 && skipped.length > 0;
    return { steps, skipped, blockedReasons, upToDate };
  }

  function createGasOtaTransport(getConfigFn, fetchFn) {
    const getCfg = getConfigFn || (() => (root.EbikeSync ? root.EbikeSync.getConfig() : { url: '', token: '' }));
    const doFetch = fetchFn || ((u, opt) => root.fetch(u, opt));

    async function post(bodyObj) {
      const cfg = getCfg();
      if (!cfg || !cfg.url || !cfg.token) {
        throw new Error('Configure Cloud Sync in Setup first.');
      }
      const res = await doFetch(cfg.url, {
        method: 'POST',
        headers: { 'Content-Type': 'text/plain;charset=utf-8' },
        body: JSON.stringify(Object.assign({ token: cfg.token }, bodyObj)),
        redirect: 'follow',
      });
      if (!res.ok) throw new Error('HTTP ' + res.status);
      const json = JSON.parse(await res.text());
      if (!json || json.status !== 'OK') {
        const raw = (json && json.error) || 'OTA GAS error';
        const err = new Error(friendlyError(raw));
        err.code = raw;
        throw err;
      }
      return json;
    }

    return {
      async list() { return post({ action: 'OTA_LIST' }); },
      async getChunk(filename, offset, length) { return post({ action: 'OTA_GET', filename, offset, length }); },
    };
  }

  function evaluateOtaSafetyGate(ctx) {
    const reasons = [];
    const connected = !!(ctx && ctx.connected);
    const usbBench = !!(ctx && ctx.usbBench);
    const telem = (ctx && ctx.telem) || {};

    if (!connected) reasons.push('Bike disconnected');
    if (ctx && ctx.plan && ctx.plan.blockedReasons && ctx.plan.blockedReasons.length) {
      for (const r of ctx.plan.blockedReasons) reasons.push(r);
    }
    if (ctx && ctx.requireStaged && (!ctx.staged || !ctx.staged.verified || !ctx.staged.bytes)) {
      reasons.push('No verified firmware staged');
    }
    if (ctx && ctx.staged && typeof ctx.selectedTarget === 'number' && Number(ctx.staged.meta.target) !== ctx.selectedTarget) {
      reasons.push('Target mismatch (MCU-01 vs MCU-03)');
    }
    const speed = Math.abs(Number(telem.speed_kmh || 0));
    const erpmF = Math.abs(Number(telem.front_erpm || telem.motor_erpm_front || 0));
    const erpmR = Math.abs(Number(telem.motor_erpm_rear || 0));
    const cad = Math.abs(Number(telem.cadence_rpm || 0));
    if (speed > 0 || erpmF > 0 || erpmR > 0 || cad > 0) {
      reasons.push('Bike must be stopped (speed/erpm/cadence = 0)');
    }
    const vbatV = Number(telem.vbat_mv ? telem.vbat_mv / 1000.0 : (telem.vbat_v || 0));
    if (!usbBench && vbatV < MIN_SAFE_VBAT_V) {
      reasons.push(`Battery low (${vbatV.toFixed(1)} V < ${MIN_SAFE_VBAT_V.toFixed(0)} V)`);
    }
    const stagedVer = (ctx && ctx.staged && ctx.staged.meta && ctx.staged.meta.version) || '';
    if (!usbBench && stagedVer && /(-dirty|\*)/i.test(String(stagedVer))) {
      reasons.push('Dirty build blocked (enable USB Bench to override)');
    }
    return { ok: reasons.length === 0, reasons };
  }

  function createOtaDriveManager(opts) {
    const transport = (opts && opts.transport) || createGasOtaTransport();
    const isOnlineFn = (opts && opts.isOnline) || (() => (root.navigator ? root.navigator.onLine !== false : true));
    const hasher = (opts && opts.sha256Hex) || sha256Hex;
    const chunkBytes = (opts && opts.chunkBytes) || DEFAULT_CHUNK_BYTES;

    let _bundle = null;
    let _items = [];
    let _stagedMap = {}; // targetId -> { meta, bytes, sha256, verified }
    let _status = 'IDLE';
    let _message = 'Not checked';
    let _progress = 0;
    let _lastCheckMs = 0;
    const _listeners = new Set();

    function notify(patch) {
      if (patch) {
        if (typeof patch.status === 'string') _status = patch.status;
        if (typeof patch.message === 'string') _message = patch.message;
        if (typeof patch.progress === 'number') _progress = patch.progress;
      }
      const snap = {
        status: _status,
        message: _message,
        progress: _progress,
        bundle: _bundle,
        items: _items.slice(),
        stagedTargets: Object.keys(_stagedMap).map(Number),
      };
      _listeners.forEach((fn) => { try { fn(snap); } catch (_) {} });
      return snap;
    }

    function clearStaged(targetOpt, reason) {
      if (typeof targetOpt === 'number') {
        delete _stagedMap[targetOpt];
      } else {
        _stagedMap = {};
      }
      _progress = 0;
      notify({ status: 'IDLE', message: reason || 'Staged firmware deleted' });
    }

    async function stageFirmware(meta) {
      if (!meta || !meta.filename || !meta.sha256) {
        throw new Error('Invalid manifest entry');
      }
      const expectedSize = Number(meta.size || 0);
      const expectedSha = String(meta.sha256 || '').toLowerCase();
      notify({ status: 'DOWNLOADING', message: `Downloading ${meta.filename}...`, progress: 0 });
      try {
        let offset = 0;
        let total = expectedSize;
        const parts = [];
        while (true) {
          const resp = await transport.getChunk(meta.filename, offset, chunkBytes);
          if (!total && resp.total_size) total = Number(resp.total_size);
          const raw = resp.b64 ? base64ToBytes(resp.b64) : new Uint8Array(0);
          if (raw.length === 0) break;
          parts.push(raw);
          offset += raw.length;
          if (total > 0) notify({ progress: Math.min(99, Math.round((offset / total) * 100)) });
          if (total > 0 && offset >= total) break;
        }
        const merged = new Uint8Array(offset);
        let pos = 0;
        for (const p of parts) { merged.set(p, pos); pos += p.length; }
        if (expectedSize > 0 && merged.length !== expectedSize) {
          throw new Error(`SIZE_MISMATCH (${merged.length} != ${expectedSize})`);
        }
        notify({ status: 'VERIFYING', message: `Verifying SHA-256 (${meta.filename})...`, progress: 100 });
        const actualSha = (await hasher(merged)).toLowerCase();
        if (actualSha !== expectedSha) throw new Error('SHA256_MISMATCH');

        const entry = { meta: Object.assign({}, meta), bytes: merged, sha256: actualSha, verified: true };
        _stagedMap[Number(meta.target)] = entry;
        notify({ status: 'READY', message: `Verified ${meta.version || meta.filename}`, progress: 100 });
        return entry;
      } catch (err) {
        delete _stagedMap[Number(meta.target)];
        _progress = 0;
        const friendly = friendlyError(err && err.message ? err.message : String(err));
        notify({ status: 'ERROR', message: `Rejected & deleted: ${friendly}` });
        throw new Error(friendly);
      }
    }

    return {
      friendlyError,
      parseManifestToBundle,
      planDualMcuUpdate,
      evaluateSafetyGate: evaluateOtaSafetyGate,
      subscribe(fn) {
        if (typeof fn === 'function') _listeners.add(fn);
        return () => _listeners.delete(fn);
      },
      getBundle() { return _bundle; },
      getItems() { return _items.slice(); },
      getStaged(targetOpt) {
        if (typeof targetOpt === 'number') return _stagedMap[targetOpt] || null;
        return _stagedMap[1] || _stagedMap[0] || null;
      },
      clearStaged,
      stageFirmware,

      async refreshList(force) {
        if (!isOnlineFn()) {
          notify({ status: 'OFFLINE', message: 'Offline — using Advanced local .bin fallback' });
          return null;
        }
        if (!force && _bundle && (Date.now() - _lastCheckMs) < 60000) {
          return _bundle;
        }
        notify({ status: 'CHECKING', message: 'Checking Drive OTA/manifest.json...' });
        try {
          const res = await transport.list();
          _bundle = parseManifestToBundle(res);
          _items = [];
          if (_bundle && _bundle.targets.mcu01) _items.push(_bundle.targets.mcu01);
          if (_bundle && _bundle.targets.mcu03) _items.push(_bundle.targets.mcu03);
          _lastCheckMs = Date.now();
          notify({
            status: 'IDLE',
            message: _bundle ? `Latest bundle: ${_bundle.bundle_id}` : 'No firmware bundle in Drive OTA/',
          });
          return _bundle;
        } catch (err) {
          const msg = friendlyError(err && err.message ? err.message : String(err));
          notify({ status: 'ERROR', message: msg });
          return null;
        }
      },
    };
  }

  root.createGasOtaTransport = createGasOtaTransport;
  root.createOtaDriveManager = createOtaDriveManager;
  root.evaluateOtaSafetyGate = evaluateOtaSafetyGate;
  root.planDualMcuUpdate = planDualMcuUpdate;
  root.parseManifestToBundle = parseManifestToBundle;
  root.EbikeOtaDrive = createOtaDriveManager({});
})(typeof window !== 'undefined' ? window : self);
