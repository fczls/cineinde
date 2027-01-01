// Pilote un Chrome sans fenêtre, sans paquet à installer (protocole DevTools, WebSocket de Node).
// Aucun accès à Internet : seules les données de ce dossier sont servies.
import { spawn } from 'node:child_process';
import { createReadStream, existsSync, mkdtempSync, readdirSync, rmSync, statSync } from 'node:fs';
import { createServer } from 'node:http';
import { homedir, tmpdir } from 'node:os';
import { extname, join, normalize, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const RACINE = fileURLToPath(new URL('../../', import.meta.url));
const ICI = fileURLToPath(new URL('./', import.meta.url));
const TYPES = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json', '.svg': 'image/svg+xml', '.webp': 'image/webp', '.png': 'image/png', '.woff2': 'font/woff2' };
const CHROMES = [process.env.CHROME, '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome', '/usr/bin/google-chrome', '/usr/bin/chromium', ...dePlaywright()];

// Un Chromium déjà téléchargé par Playwright pour un autre projet fait aussi l'affaire.
function dePlaywright() {
  const cache = join(homedir(), 'Library/Caches/ms-playwright');
  if (!existsSync(cache)) return [];
  return readdirSync(cache).filter(d => d.startsWith('chromium_headless_shell-')).sort().reverse()
    .flatMap(d => readdirSync(join(cache, d)).filter(s => s.startsWith('chrome-')).map(s => join(cache, d, s, 'chrome-headless-shell')));
}
export const pause = ms => new Promise(r => setTimeout(r, ms));

// « Maintenant » = jeudi 31 décembre 2026 à midi par défaut, et le temps continue de s'écouler.
const horloge = jour => `(() => { const Vraie = Date, ecart = new Vraie(2026, 11, ${jour}, 12).getTime() - Vraie.now();
  window.Date = class extends Vraie {
    constructor(...a) { super(...(a.length ? a : [Vraie.now() + ecart])); }
    static now() { return Vraie.now() + ecart; }
  };
  window.__erreurs = [];
  addEventListener('error', e => e.message && __erreurs.push(e.message));
  addEventListener('unhandledrejection', e => __erreurs.push(String(e.reason))); })();`;

/**
 * `pages` : des pages servies depuis la mémoire, sous leur nom, à la racine du site.
 * `jour` : le jour de décembre qu'on est. `absents` : fichiers introuvables. `muets` : fichiers qui n'arrivent jamais.
 * `avant` : un script exécuté avant ceux de la page.
 */
export async function ouvrirNavigateur({ pages = {}, jour = 31, absents = [], muets = [], avant = '' } = {}) {
  // Avant d'ouvrir quoi que ce soit : un serveur resté ouvert empêcherait la commande de finir.
  const executable = CHROMES.find(c => c && existsSync(c));
  if (!executable) throw new Error('Chrome introuvable : indiquer son chemin dans la variable CHROME.');
  const serveur = createServer((req, res) => {
    const chemin = decodeURIComponent(new URL(req.url, 'http://x').pathname);
    if (muets.includes(chemin.slice(1))) return;
    if (absents.includes(chemin.slice(1))) { res.writeHead(404).end(); return; }
    if (pages[chemin.slice(1)] !== undefined) { res.writeHead(200, { 'content-type': 'text/html' }).end(pages[chemin.slice(1)]); return; }
    const base = ['/programme.json', '/fiches.json'].includes(chemin) ? ICI : RACINE;
    const fichier = normalize(join(base, chemin));
    if (!fichier.startsWith(base.replace(/\/$/, '') + sep) || !existsSync(fichier) || !statSync(fichier).isFile()) { res.writeHead(404).end(); return; }
    res.writeHead(200, { 'content-type': TYPES[extname(fichier)] || 'application/octet-stream' });
    createReadStream(fichier).pipe(res);
  });
  await new Promise(r => serveur.listen(0, '127.0.0.1', r));
  const origine = `http://127.0.0.1:${serveur.address().port}`;

  const profil = mkdtempSync(join(tmpdir(), 'parcours-'));
  const chrome = spawn(executable, ['--headless=new', '--remote-debugging-port=0', `--user-data-dir=${profil}`, '--no-first-run',
    // Une souris, sur toutes les machines : sous Linux sans écran, Chrome dit n'en avoir aucune et rien ne se survole.
    '--blink-settings=primaryHoverType=2,availableHoverTypes=2,primaryPointerType=4,availablePointerTypes=4',
    '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1', 'about:blank'], { env: { ...process.env, TZ: 'Europe/Paris' } });
  const port = await new Promise((ok, non) => {
    let sortie = '';
    const delai = setTimeout(() => non(new Error('Chrome ne démarre pas : ' + sortie.slice(-500))), 20000);
    chrome.stderr.on('data', d => { sortie += d; const m = sortie.match(/ws:\/\/127\.0\.0\.1:(\d+)\//); if (m) { clearTimeout(delai); ok(m[1]); } });
  });
  const cibles = await (await fetch(`http://127.0.0.1:${port}/json`)).json();
  const ws = new WebSocket(cibles.find(c => c.type === 'page').webSocketDebuggerUrl);
  await new Promise((ok, non) => { ws.onopen = ok; ws.onerror = non; });
  let n = 0;
  const attentes = new Map();
  ws.onmessage = ({ data }) => {
    const m = JSON.parse(data), a = attentes.get(m.id);
    if (a) { attentes.delete(m.id); m.error ? a.non(new Error(m.error.message)) : a.ok(m.result); }
  };
  const envoyer = (method, params = {}) => new Promise((ok, non) => { attentes.set(++n, { ok, non }); ws.send(JSON.stringify({ id: n, method, params })); });

  await envoyer('Page.enable');
  await envoyer('Page.addScriptToEvaluateOnNewDocument', { source: horloge(jour) + avant });
  await envoyer('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-reduced-motion', value: 'reduce' }] });

  const lire = async expression => {
    const r = await envoyer('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
    if (r.exceptionDetails) throw new Error(r.exceptionDetails.exception?.description || r.exceptionDetails.text);
    return r.result.value;
  };
  async function attendre(expression, quoi, delai = 4000) {
    for (const fin = Date.now() + delai; Date.now() < fin; await pause(50)) if (await lire(expression)) return;
    throw new Error(`Jamais vu : ${quoi} (page ${await lire('document.visibilityState')})`);
  }
  // Ce qu'un visiteur voit et touche : un texte ou un nom accessible, jamais une classe.
  const trouver = (nom, dans) => `(() => {
    const vu = e => e.checkVisibility({ opacityProperty: true, visibilityProperty: true }) && e.getBoundingClientRect().width > 1;
    const zone = document.querySelector(${JSON.stringify(dans)}), nom = ${JSON.stringify(nom)}.toLowerCase();
    if (!zone) return null;
    const tous = [...zone.querySelectorAll('*')].filter(vu);
    const nomme = tous.find(e => e.matches('button,a,[role=tab]') && (e.getAttribute('aria-label') || e.getAttribute('title') || '').toLowerCase() === nom);
    return nomme || tous.reverse().find(e => e.textContent.replace(/\\s+/g, ' ').trim().toLowerCase() === nom) || null; })()`;

  return {
    lire, attendre,
    async aller(page, { largeur = 1280, hauteur = 900, charge = true } = {}) {
      // Un lien « nouvel onglet » cliqué juste avant laisse la page en arrière-plan : ses fondus ne se jouent plus.
      await envoyer('Page.bringToFront');
      await envoyer('Emulation.setDeviceMetricsOverride', { width: largeur, height: hauteur, deviceScaleFactor: 1, mobile: false });
      await envoyer('Page.navigate', { url: 'about:blank' });
      await envoyer('Page.navigate', { url: `${origine}/${page}` });
      // `charge: false` : on veut voir la page pendant qu'elle charge.
      if (charge) await attendre(`document.readyState === 'complete' && !document.getElementById('skeletons')`, 'la fin du chargement', 15000);
      else await attendre(`!!document.getElementById('skeletons')`, 'l’écran de chargement');
    },
    voit: (nom, dans = 'body') => lire(`!!${trouver(nom, dans)}`),
    async attendreTexte(nom, dans = 'body') { await attendre(`!!${trouver(nom, dans)}`, `« ${nom} » dans ${dans}`); },
    /** La souris posée sur l'élément, sans cliquer. */
    async survoler(nom, dans = 'body') {
      await attendre(`!!${trouver(nom, dans)}`, `« ${nom} » à survoler dans ${dans}`);
      const { x, y } = await lire(`(() => { const r = ${trouver(nom, dans)}.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`);
      await envoyer('Input.dispatchMouseEvent', { type: 'mouseMoved', x, y });
    },
    /** Vrai clic de souris au centre de l'élément : ce qui le recouvre reçoit le clic, comme pour un visiteur. */
    async cliquer(nom, dans = 'body') {
      await attendre(`!!${trouver(nom, dans)}`, `« ${nom} » à cliquer dans ${dans}`);
      await lire(`${trouver(nom, dans)}.scrollIntoView({ block: 'center', behavior: 'instant' })`);
      await pause(100);
      const { x, y } = await lire(`(() => { const r = ${trouver(nom, dans)}.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`);
      for (const type of ['mouseMoved', 'mousePressed', 'mouseReleased']) await envoyer('Input.dispatchMouseEvent', { type, x, y, button: 'left', clickCount: 1 });
      await pause(150);
    },
    /** Le focus posé sur l'élément, puis une vraie touche du clavier (Entrée par défaut, Échap ou une flèche). */
    async clavier(nom, dans = 'body', touche = 'Enter') {
      await attendre(`!!${trouver(nom, dans)}`, `« ${nom} » au clavier dans ${dans}`);
      await lire(`${trouver(nom, dans)}.closest('button,a').focus()`);
      const CODES = { Escape: 27, ArrowLeft: 37, ArrowRight: 39 };
      const t = touche === 'Enter' ? { key: 'Enter', code: 'Enter', windowsVirtualKeyCode: 13, text: '\r' } : { key: touche, code: touche, windowsVirtualKeyCode: CODES[touche] };
      for (const type of ['keyDown', 'keyUp']) await envoyer('Input.dispatchKeyEvent', { type, ...t });
      await pause(150);
    },
    erreurs: () => lire('window.__erreurs'),
    photo: async () => Buffer.from((await envoyer('Page.captureScreenshot', { format: 'png' })).data, 'base64'),
    async fermer() { ws.close(); chrome.kill(); serveur.closeAllConnections(); serveur.close(); await pause(300); rmSync(profil, { recursive: true, force: true, maxRetries: 5 }); },
  };
}
