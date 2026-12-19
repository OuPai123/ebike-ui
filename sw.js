const CACHE_NAME = 'ebike-paiou-pwa-v14';
const ASSETS = [
  './',
  './index.html',
  './manifest.webmanifest',
  './js/db.js',
  './js/sync.js',
  './js/daq_store.js',
  './js/daq_sync.js',
  './js/ota_drive.js',
  './icon-192.png',
  './icon-512.png',
];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(ASSETS)).then(() => self.skipWaiting())
  );
});

self.addEventListener('sync', (event) => {
  if (event.tag === 'daq-sync') {
    event.waitUntil((async () => {
      try {
        importScripts('./js/db.js', './js/daq_store.js', './js/daq_sync.js');
        if (self.EbikeDaqSync && typeof self.EbikeDaqSync.kick === 'function') {
          await self.EbikeDaqSync.kick('bgsync');
        }
      } catch (_) {}
    })());
  }
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
});

self.addEventListener('sync', (event) => {
  if (event.tag === 'daq-sync') {
    event.waitUntil((async () => {
      try {
        importScripts('./js/db.js', './js/daq_store.js', './js/daq_sync.js');
        if (self.EbikeDaqSync && typeof self.EbikeDaqSync.kick === 'function') {
          await self.EbikeDaqSync.kick('bgsync');
        }
      } catch (_) {}
    })());
  }
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;

  let url;
  try {
    url = new URL(req.url);
  } catch (_) {
    return;
  }

  // Strictly Network-Only for GAS Web App, cross-origin requests, or explicit bypass
  if (
    url.origin !== self.location.origin ||
    url.hostname.endsWith('script.google.com') ||
    url.hostname.endsWith('script.googleusercontent.com') ||
    url.hostname.endsWith('googleapis.com') ||
    url.hostname.endsWith('drive.google.com') ||
    url.searchParams.has('no-cache')
  ) {
    return;
  }

  // Cache-First for same-origin App Shell assets with background cache population
  event.respondWith(
    caches.match(req).then((cached) => {
      if (cached) return cached;
      return fetch(req).then((res) => {
        if (res && res.ok) {
          const copy = res.clone();
          caches.open(CACHE_NAME).then((cache) => cache.put(req, copy));
        }
        return res;
      });
    })
  );
});

self.addEventListener('sync', (event) => {
  if (event.tag === 'daq-sync') {
    event.waitUntil((async () => {
      try {
        importScripts('./js/db.js', './js/daq_store.js', './js/daq_sync.js');
        if (self.EbikeDaqSync && typeof self.EbikeDaqSync.kick === 'function') {
          await self.EbikeDaqSync.kick('bgsync');
        }
      } catch (_) {}
    })());
  }
});
