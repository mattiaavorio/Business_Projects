// Service worker: l'app si apre anche senza rete.
// - All'installazione mette in cache la pagina e i file che carica (JS, CSS, font, icone).
// - Pagine e file dell'app: rete prima (sempre l'ultima versione), cache come ripiego senza rete.
// - Supabase e ogni altro dominio: mai in cache (i dati offline sono la copia locale dell'app, src/data/local.ts).
const CACHE = 'budget-shell-v4'
const SHELL = ['/', '/manifest.webmanifest', '/favicon.svg', '/apple-touch-icon.png?v=2', '/icon-192.png?v=2', '/icon-512.png?v=2']

async function precache() {
  const cache = await caches.open(CACHE)
  await cache.addAll(SHELL)
  // i file con l'hash di Vite (/assets/index-xxxx.js…) li leggo dalla pagina appena scaricata
  const html = await (await cache.match('/')).text()
  const assets = [...html.matchAll(/(?:src|href)="(\/assets\/[^"]+)"/g)].map((m) => m[1])
  await cache.addAll([...new Set(assets)])
  // i font sono richiamati dal CSS (url(/assets/inter-…woff2))
  const fonts = []
  for (const css of assets.filter((a) => a.endsWith('.css'))) {
    const text = await (await cache.match(css)).text()
    fonts.push(...[...text.matchAll(/url\((\/assets\/[^)]+\.woff2)\)/g)].map((m) => m[1]))
  }
  await cache.addAll([...new Set(fonts)])
}

self.addEventListener('install', (e) => {
  e.waitUntil(precache().catch(() => {}).then(() => self.skipWaiting()))
})

self.addEventListener('activate', (e) => {
  e.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE).map((k) => caches.delete(k))))
      .then(() => self.clients.claim()),
  )
})

self.addEventListener('fetch', (e) => {
  const req = e.request
  const url = new URL(req.url)
  if (req.method !== 'GET' || url.origin !== self.location.origin) return // Supabase e simili: niente cache
  e.respondWith(
    fetch(req)
      .then((res) => {
        if (res.ok) {
          const copy = res.clone()
          caches.open(CACHE).then((c) => c.put(req.mode === 'navigate' ? '/' : req, copy))
        }
        return res
      })
      .catch(async () => (await caches.match(req, { ignoreSearch: req.mode === 'navigate' })) ?? (await caches.match('/'))),
  )
})
