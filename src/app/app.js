// ═══════════════════════════════════════════════════════════
// CONFIG
// Supabase = source principale. Si vide, fallback sur programme.json puis FILMS_DATA.
// ═══════════════════════════════════════════════════════════
const SUPABASE_URL = 'https://aaquwublsnfvpklxwxzz.supabase.co';      // https://xxx.supabase.co — depuis Dashboard → Settings → API
const SUPABASE_ANON_KEY = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6ImFhcXV3dWJsc25mdnBrbHh3eHp6Iiwicm9sZSI6ImFub24iLCJpYXQiOjE3NzMwMjcwNDEsImV4cCI6MjA4ODYwMzA0MX0.PPb9-tnEapTnEZ7Ayv--Qk7KDyKPhW5UL6E6_u1qXI8'; // clé anon (publique, safe pour le frontend)

// Clé OMDb gratuite : https://www.omdbapi.com/apikey.aspx
const OMDB_KEY = '822f09ad'; // clé démo publique OMDb (fallback d'enrichissement des trous)
// Enrichissement TMDB retiré du front : les métadonnées (poster, synopsis, cast, note)
// sont désormais produites côté serveur par le scraper et servies via Supabase / programme.json.
const POSTER_FALLBACK = 'https://images.unsplash.com/photo-1696426483316-7f57831dadc8?w=400&q=80'; // camera on tripod

// ═══════════════════════════════════════════════════════════
// FILMS — imdbId pour OMDb, images de secours intégrées
// ═══════════════════════════════════════════════════════════
const FILMS_DATA = [
  {
    titre:"Perfect Days",         titreOriginal:"Perfect Days",
    annee:2023, realisateur:"Wim Wenders",    duree:124, genres:["Drame"],
    note:8.1, imdbId:"tt27503384",
    // couleur de fond dominant du poster (pour le placeholder)
    color:"#2a3040",
    synopsis:"À Tokyo, Hirayama mène une vie simple mais intérieurement riche. Agent d'entretien des toilettes publiques, il vit au rythme de ses cassettes de musique des années 70 et de ses habitudes immuables.",
    seances:[{h:"11:00",v:"VOSTFR",j:0},{h:"16:30",v:"VOSTFR",j:0},{h:"19:15",v:"VOSTFR",j:1},{h:"14:00",v:"VOSTFR",j:2},{h:"20:00",v:"VOSTFR",j:4}]
  },
  {
    titre:"Oppenheimer",          titreOriginal:"Oppenheimer",
    annee:2023, realisateur:"Christopher Nolan", duree:180, genres:["Biopic","Thriller"],
    note:8.3, imdbId:"tt15398776",
    color:"#1a1a0e",
    synopsis:"L'histoire de J. Robert Oppenheimer et son rôle dans le développement de la bombe atomique. Un portrait saisissant d'un homme tiraillé entre ambition scientifique et responsabilité morale.",
    seances:[{h:"13:30",v:"VF",j:0},{h:"18:00",v:"VOSTFR",j:0},{h:"21:00",v:"VF",j:0},{h:"15:00",v:"VOSTFR",j:1},{h:"20:30",v:"VF",j:3},{h:"18:00",v:"VOSTFR",j:5}]
  },
  {
    titre:"La Chimère",           titreOriginal:"La Chimera",
    annee:2023, realisateur:"Alice Rohrwacher", duree:130, genres:["Drame","Mystère"],
    note:7.5, imdbId:"tt14539648",
    color:"#2a1e10",
    synopsis:"Dans les années 80 en Toscane, Arthur erre avec une bande de pilleurs de trésors étrusques, hanté par l'absence de Beniamina.",
    seances:[{h:"15:00",v:"VOSTFR",j:0},{h:"21:00",v:"VOSTFR",j:0},{h:"17:30",v:"VOSTFR",j:2},{h:"20:00",v:"VOSTFR",j:4},{h:"14:30",v:"VOSTFR",j:6}]
  },
  {
    titre:"Dune : Deuxième Partie", titreOriginal:"Dune: Part Two",
    annee:2024, realisateur:"Denis Villeneuve", duree:166, genres:["SF","Aventure"],
    note:8.5, imdbId:"tt15239678",
    color:"#1e1608",
    synopsis:"Paul Atréides unit ses forces avec les Fremen pour mener la guerre sainte contre ceux qui ont détruit sa famille, tout en découvrant son véritable destin.",
    seances:[{h:"14:15",v:"VF",j:0},{h:"16:45",v:"VOSTFR",j:0},{h:"20:00",v:"VF",j:0},{h:"13:00",v:"VF",j:1},{h:"19:30",v:"VOSTFR",j:2},{h:"21:15",v:"VF",j:3}]
  },
  {
    titre:"Anatomie d'une Chute", titreOriginal:"Anatomie d'une chute",
    annee:2023, realisateur:"Justine Triet",    duree:152, genres:["Thriller","Drame"],
    note:7.9, imdbId:"tt17009710",
    color:"#101820",
    synopsis:"Sandra est accusée du meurtre de son mari retrouvé mort au pied de leur chalet dans les Alpes. Lors du procès, l'anatomie de leur couple se dévoile.",
    seances:[{h:"18:30",v:"VF",j:0},{h:"11:00",v:"VF",j:1},{h:"20:30",v:"VOSTFR",j:3},{h:"16:00",v:"VF",j:5},{h:"19:00",v:"VF",j:6}]
  },
  {
    titre:"Monster",              titreOriginal:"Kaibutsu",
    annee:2023, realisateur:"Hirokazu Kore-eda", duree:126, genres:["Drame"],
    note:7.8, imdbId:"tt21215016",
    color:"#0e1a14",
    synopsis:"Après un incident à l'école de son fils, une mère pense que le professeur est responsable. La vérité se révèle progressivement sous trois points de vue différents.",
    seances:[{h:"14:15",v:"VOSTFR",j:0},{h:"19:45",v:"VOSTFR",j:0},{h:"16:00",v:"VOSTFR",j:2},{h:"20:45",v:"VOSTFR",j:4}]
  },
  {
    titre:"Le Grand Bleu",        titreOriginal:"Le Grand Bleu",
    annee:1988, realisateur:"Luc Besson",      duree:168, genres:["Aventure","Drame"],
    note:7.9, imdbId:"tt0095250",
    color:"#081828",
    synopsis:"La rivalité entre deux plongeurs d'apnée, Enzo et Jacques. Reprise du grand classique de Luc Besson dans une magnifique copie restaurée 4K.",
    seances:[{h:"17:00",v:"VF",j:0},{h:"20:45",v:"VF",j:1},{h:"14:30",v:"VF",j:3}]
  },
  {
    titre:"Jeanne du Barry",      titreOriginal:"Jeanne du Barry",
    annee:2023, realisateur:"Maïwenn",         duree:116, genres:["Historique","Drame"],
    note:6.4, imdbId:"tt13287846",
    color:"#1e1408",
    synopsis:"L'ascension de Jeanne Vaubernier, fille du peuple, jusqu'au rang de favorite de Louis XV à Versailles. Une plongée somptueuse dans les fastes de la cour royale.",
    seances:[{h:"11:30",v:"VF",j:0},{h:"13:45",v:"VF",j:2},{h:"11:00",v:"VF",j:4},{h:"16:30",v:"VF",j:6}]
  },
];

// ═══════════════════════════════════════════════════════════
// UTILS
// ═══════════════════════════════════════════════════════════
const JOURS    = ['Dim','Lun','Mar','Mer','Jeu','Ven','Sam'];
const addDays  = (d,n) => { const r=new Date(d); r.setDate(r.getDate()+n); return r; };
const sameDay  = (a,b) => a.toDateString()===b.toDateString();
const dKey     = d => { const y=d.getFullYear(),m=String(d.getMonth()+1).padStart(2,'0'),j=String(d.getDate()).padStart(2,'0'); return `${y}-${m}-${j}`; };
const now      = () => new Date();
const parseH   = h => { const [hh,mm]=h.split(':').map(Number),d=new Date(); d.setHours(hh,mm,0,0); return d; };
const isPast   = h => parseH(h) < now();
const isSoon   = h => { const dt=(parseH(h)-now())/60000; return dt>=0&&dt<=60; };
const esc      = s => String(s).replace(/\\/g,'\\\\').replace(/'/g,"\\'");
const escAttr  = s => String(s).replace(/"/g,'&quot;').replace(/\\/g,'\\\\');
const escHtml  = s => String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');

// ═══════════════════════════════════════════════════════════
// RÉSERVATION — deep-link billetterie (cf. doc de recherche « Accès
// billetterie »). Option A « câbler l'existant » : le front rend resa_url.
// Rollback = passer ENABLE_RESA_LINKS à false (1 booléen, 1 commit).
// ═══════════════════════════════════════════════════════════
const ENABLE_RESA_LINKS = true;

// Condition Sécu ② : re-validation côté front. Le front lit deux sources
// (Supabase + JSON de repli) et ne doit faire confiance à aucune : il n'y a
// pas de CSP posable sur GitHub Pages, l'allowlist EST la seule défense.
// N'accepte qu'un https vers un hôte de billetterie connu ; tout le reste
// (javascript:, data:, http:, hôte tiers) est rejeté silencieusement.
function safeResaUrl(u) {
  if (typeof u !== 'string' || !u) return null;
  let p;
  try { p = new URL(u); } catch { return null; }
  if (p.protocol !== 'https:') return null;
  const h = p.hostname.toLowerCase();
  if (/(^|\.)cotecine\.fr$/.test(h) || h === 'www.ticketingcine.com') return p.href;
  return null;
}

// Billet (réf. Ticket-detail.svg). Silhouette partagée par les deux composants ;
// les dégradés (liste) vivent dans un <defs> unique injecté dans le DOM
// (#tkGradFill / #tkGradStroke) pour éviter des IDs dupliqués sur 30 boutons.
const _TK_FILL = 'M20.4227 5.51439C20.6057 5.46536 20.7617 5.34564 20.8564 5.18158C20.9511 5.01752 20.9768 4.82256 20.9277 4.63957L20.1883 1.87978C20.0902 1.51381 19.8508 1.20179 19.5226 1.01234C19.1945 0.822905 18.8046 0.771568 18.4386 0.86963L1.87989 5.30653C1.51392 5.40459 1.2019 5.64402 1.01246 5.97214C0.823016 6.30026 0.77168 6.69019 0.869741 7.05616L1.60922 9.81595C1.65826 9.99894 1.77797 10.155 1.94203 10.2497C2.10609 10.3444 2.30106 10.3701 2.48404 10.321C3.033 10.1739 3.6179 10.2509 4.11008 10.5351C4.60226 10.8193 4.9614 11.2873 5.1085 11.8363C5.25559 12.3852 5.17858 12.9701 4.89442 13.4623C4.61026 13.9545 4.14222 14.3136 3.59327 14.4607C3.41028 14.5097 3.25427 14.6295 3.15955 14.7935C3.06483 14.9576 3.03916 15.1525 3.08819 15.3355L3.82767 18.0953C3.92574 18.4613 4.16516 18.7733 4.49328 18.9628C4.8214 19.1522 5.21134 19.2035 5.57731 19.1055L22.136 14.6686C22.502 14.5705 22.814 14.3311 23.0035 14.003C23.1929 13.6748 23.2443 13.2849 23.1462 12.9189L22.4067 10.1591C22.3577 9.97616 22.238 9.82015 22.0739 9.72543C21.9098 9.63071 21.7149 9.60504 21.5319 9.65407C20.9829 9.80116 20.398 9.72416 19.9058 9.44C19.4137 9.15584 19.0545 8.6878 18.9074 8.13884C18.7603 7.58989 18.8373 7.00498 19.1215 6.5128C19.4057 6.02062 19.8737 5.66148 20.4227 5.51439ZM4.63447 15.5867C5.37188 15.2194 5.95963 14.6085 6.29813 13.8574C6.63663 13.1063 6.70507 12.2613 6.49185 11.4656C6.27863 10.6698 5.79686 9.97226 5.12817 9.49107C4.45948 9.00988 3.645 8.77465 2.82273 8.82526L2.24964 6.68642L7.07926 5.39233L10.0372 16.4315L5.20757 17.7256L4.63447 15.5867Z';
const _TK_STROKE = 'M1.93387 5.50741L18.4923 1.07059C18.8049 0.986825 19.1384 1.03058 19.4187 1.1924C19.699 1.35421 19.9036 1.62115 19.9874 1.93375L20.7269 4.69381C20.7615 4.82331 20.7431 4.96138 20.6761 5.07747C20.609 5.19356 20.4987 5.27856 20.3692 5.31336C19.7669 5.47475 19.2528 5.86878 18.941 6.40882C18.6293 6.94873 18.5449 7.5903 18.7062 8.19248C18.8676 8.79481 19.2616 9.30892 19.8016 9.62071C20.3416 9.93245 20.9839 10.0167 21.5862 9.85529C21.7157 9.8207 21.8538 9.83914 21.9699 9.90616C22.086 9.97327 22.1711 10.0835 22.2058 10.213L22.9453 12.973C23.029 13.2854 22.9849 13.6184 22.8233 13.8985C22.6615 14.1787 22.3945 14.3834 22.0819 14.4671L5.52346 18.904C5.21086 18.9877 4.87736 18.944 4.59709 18.7822C4.31708 18.6204 4.11244 18.3541 4.02867 18.0417L3.28911 15.2817C3.25441 15.1522 3.27301 15.0142 3.33998 14.898C3.40701 14.7819 3.51737 14.6969 3.64681 14.6621C4.2491 14.5008 4.76324 14.1067 5.07503 13.5667C5.38682 13.0267 5.47101 12.3844 5.30961 11.7821C5.14819 11.1799 4.75427 10.6665 4.21441 10.3548C3.67438 10.043 3.03213 9.95882 2.4298 10.1202C2.3003 10.1548 2.16223 10.1364 2.04614 10.0693C1.93005 10.0023 1.84505 9.89196 1.81025 9.76252L1.0707 7.00246C0.986937 6.68986 1.03069 6.35636 1.19251 6.07609C1.35432 5.79582 1.62127 5.59117 1.93387 5.50741ZM2.66611 9.04386L2.83506 9.03297C3.60937 8.98532 4.37727 9.20706 5.00695 9.66018C5.63639 10.1132 6.08984 10.7701 6.29063 11.5192C6.49141 12.2685 6.42743 13.0647 6.1087 13.772C5.78994 14.4792 5.23554 15.0543 4.54114 15.4002L4.38963 15.4761L5.06069 17.9806L10.2922 16.5788L7.22652 5.13767L1.99505 6.53944L2.66611 9.04386Z';
// Composant 2 (liste) — billet métallique dégradé, tel que l'asset.
const TICKET_SVG_LIST = '<svg class="rz-tkt" width="24" height="20" viewBox="0 0 24 20" fill="none" aria-hidden="true"><path d="' + _TK_FILL + '" fill="url(#tkGradFill)"/><path d="' + _TK_STROKE + '" stroke="url(#tkGradStroke)" stroke-opacity="0.4" stroke-width="0.416667"/></svg>';
// Composant 1 (détail) — même silhouette, aplat #CFBFAF, hauteur 20px.
const TICKET_SVG_DETAIL = '<svg class="dc-tkt" width="24" height="20" viewBox="0 0 24 20" fill="none" aria-hidden="true"><path d="' + _TK_FILL + '"/></svg>';
// Composant « info réservation » (fiche) — billet métallique dégradé, identique
// à celui de la liste ; c'est la pastille sombre qui l'entoure qui change de taille.
const TICKET_SVG_HINT = '<svg class="d-resa-tkt" width="24" height="20" viewBox="0 0 24 20" fill="none" aria-hidden="true"><path d="' + _TK_FILL + '" fill="url(#tkGradFill)"/><path d="' + _TK_STROKE + '" stroke="url(#tkGradStroke)" stroke-opacity="0.4" stroke-width="0.416667"/></svg>';

// Composant 2 — bouton créneau des cartes film. Lien valide → <a> réservable
// (survol : l'horaire se réduit et remonte à la place de la langue, « Réserver »
// + billet apparaissent du bas vers le haut) ; sinon → bouton informatif qui
// ouvre la fiche, SANS la fausse promesse « Réserver » (scénario S2).
function cardSlotHtml(s, cls, ver, film, cinema) {
  const url = (ENABLE_RESA_LINKS && cls !== 'past') ? safeResaUrl(s.resa_url) : null;
  const timeH = escHtml(s.h);
  if (url) {
    const aria = 'Réserver ' + s.h + (cinema ? ' à ' + cinema : '') + ' — ' + film.titre;
    return '<a class="card-time-btn resa js-resa ' + cls + '" href="' + escAttr(url) + '" target="_blank" rel="noopener noreferrer" aria-label="' + escAttr(aria) + '" onclick="event.stopPropagation()">'
      + '<span class="rz-time">' + timeH + '</span>'
      + '<span class="rz-ver">' + escHtml(ver) + '</span>'
      + '<span class="rz-lbl">Réserver</span>'
      + '<span class="rz-tkt-wrap">' + TICKET_SVG_LIST + '</span>'
      + '</a>';
  }
  const aria = s.h + (cinema ? ' · ' + cinema : '') + ' — ' + film.titre;
  return '<button type="button" class="card-time-btn ' + cls + '" aria-label="' + escAttr(aria) + '" onclick="event.stopPropagation();openFilm(\'' + esc(film.titre) + '\')">' + timeH + '<span class="slot-ver">' + escHtml(ver) + '</span></button>';
}

// Composant 1 — pastille de la fiche « Séances de la semaine ». Lien valide →
// <a> réservable (survol : la version bascule en billet) ; sinon → pastille
// informative (span) inchangée.
function detailChipHtml(s, past, soon) {
  const cls = (past ? ' past' : '');
  const url = (ENABLE_RESA_LINKS && !past) ? safeResaUrl(s.resa_url) : null;
  const timeH = escHtml(s.h), verH = escHtml(s.v);
  if (url) {
    const aria = 'Réserver ' + s.h + (s.cinema ? ' · ' + (SHORT_CINEMA[s.cinema] || s.cinema) : '');
    return '<a class="d-chip resa js-resa' + cls + '" href="' + escAttr(url) + '" target="_blank" rel="noopener noreferrer" aria-label="' + escAttr(aria) + '">'
      + '<span class="dc-time">' + timeH + '</span>'
      + '<span class="dc-swap"><span class="dc-ver">' + verH + '</span>' + TICKET_SVG_DETAIL + '</span>'
      + '</a>';
  }
  return '<div class="d-chip' + cls + '"><span class="dc-time">' + timeH + '</span><span class="cv">' + verH + '</span></div>';
}
// Clé normalisée pour déduplication (même film à Comoedia/Lumière avec variantes de casse)
// ⚠️ Miroir de `_normalize_title_key` (back) — contrat C3, à garder en phase.
// L'apostrophe typographique est ramenée à l'apostrophe droite : les sources
// mélangent les deux d'une page à l'autre, et sans ça le même film compte pour
// deux (ni affiche, ni lien vers la fiche).
const normalizeTitle = t => (t||'').toLowerCase().trim().replace(/[’ʼ]/g,"'").replace(/\s+/g,' ');
// Clé de regroupement « Tous les cinémas » : l'imdbId est l'identifiant
// canonique (aligné sur la dédup back par imdb_id) → il fusionne les variantes
// de casse ET sépare les vrais homonymes (ex. La Chaleur 1938 vs 2026, imdbId
// différents). Repli sur le titre normalisé quand l'imdbId manque.
// Titre CANONIQUE pour le regroupement : au-delà de la casse et des accents,
// il neutralise ce qui varie d'une source à l'autre sans changer le film —
// ponctuation (« - », « : », apostrophes droites ou typographiques) et chiffres
// romains. Sans ça « La Bataille de Gaulle - partie 1 : L'Âge de Fer » (Lumière)
// et « La Bataille de Gaulle Partie I : L'Âge de Fer » (Comoedia) faisaient deux
// lignes dans la liste tous cinémas. Les parties restent distinctes : I→1, II→2.
const _ROMAINS = { i: '1', ii: '2', iii: '3', iv: '4', v: '5' };
function titreCanon(t) {
  return normalizeTitle(t || '')
    .replace(/[’'`\-:,!?.]/g, ' ')
    .split(/\s+/)
    .map(m => _ROMAINS[m] || m)
    .filter(Boolean)
    .join(' ');
}
const filmGroupKey = f => f && f.imdbId ? 'imdb:'+f.imdbId : 'titre:'+titreCanon(f && f.titre);
// Format horaire compact (14:30 → 14h30)
const formatTimeCompact = h => (h||'').replace(':','h');

// Semaine mer→mar : retourne { start (mercredi), days [Date x 7] }
function getWeekBounds(ref) {
  const d = new Date(ref); d.setHours(0,0,0,0);
  const dow = d.getDay(); // 0=Dim, 3=Mer
  const offset = dow >= 3 ? dow - 3 : dow + 4;
  const start = addDays(d, -offset);
  return { start, days: [0,1,2,3,4,5,6].map(i => addDays(start, i)) };
}

function updateHeaderSubtitle() {
  const el = document.getElementById('headerSubtitle');
  if (!el) return;
  const today = new Date(); today.setHours(0,0,0,0);
  const { start, days } = getWeekBounds(today);
  const mer = start;
  const mar = days[6];
  const fmt = d => d.toLocaleDateString('fr-FR', { weekday:'long', day:'numeric', month:'long' });
  el.textContent = 'DU ' + fmt(mer).toUpperCase() + ' AU ' + fmt(mar).toUpperCase();
}

// ═══════════════════════════════════════════════════════════
// OMDb (fallback d'enrichissement des champs manquants)
// ═══════════════════════════════════════════════════════════
let omdbCache = {};
let omdbByTitleCache = {};

async function fetchOMDb(imdbId) {
  if (imdbId in omdbCache) return omdbCache[imdbId];
  try {
    const url = `https://www.omdbapi.com/?i=${imdbId}&apikey=${OMDB_KEY}&plot=full`;
    const r = await fetch(url);
    if (!r.ok) return omdbCache[imdbId] = null;
    const d = await r.json();
    if (d.Response === 'False') return omdbCache[imdbId] = null;
    return omdbCache[imdbId] = d;
  } catch { return omdbCache[imdbId] = null; }
}

async function fetchOMDbByTitle(titre, annee) {
  const key = `${titre}|${annee || ''}`;
  if (key in omdbByTitleCache) return omdbByTitleCache[key];
  try {
    let url = `https://www.omdbapi.com/?t=${encodeURIComponent(titre)}&apikey=${OMDB_KEY}&type=movie`;
    if (annee) url += `&y=${annee}`;
    const r = await fetch(url);
    if (!r.ok) return omdbByTitleCache[key] = null;
    const d = await r.json();
    // If not found with year, retry without year
    if (d.Response === 'False' && annee) {
      const r2 = await fetch(`https://www.omdbapi.com/?t=${encodeURIComponent(titre)}&apikey=${OMDB_KEY}&type=movie`);
      if (r2.ok) {
        const d2 = await r2.json();
        if (d2.Response === 'True') return omdbByTitleCache[key] = d2;
      }
    }
    if (d.Response === 'False') return omdbByTitleCache[key] = null;
    return omdbByTitleCache[key] = d;
  } catch { return omdbByTitleCache[key] = null; }
}

async function enrichFilm(f) {
  const titreOrig = f.titreOriginal || null;
  const titreFr   = f.titre;
  let o = null;

  // OMDb en fallback pour les champs encore manquants (dont affiche).
  // L'enrichissement TMDB principal est fait côté serveur (scraper) — voir programme.json.
  const needsMore = !f._cast || !f._synopsis || !f._poster;
  if (needsMore) {
    if (f.imdbId) o = await fetchOMDb(f.imdbId);
    // Essai par titre original puis français si pas d'imdbId ou OMDb vide
    if (!o && titreOrig) o = await fetchOMDbByTitle(titreOrig, f.annee);
    if (!o && titreFr !== titreOrig) o = await fetchOMDbByTitle(titreFr, f.annee);
    if (o) {
      if (!f.imdbId && o.imdbID)                                         f.imdbId    = o.imdbID;
      if (!f._poster   && o.Poster   && o.Poster   !== 'N/A')            f._poster   = o.Poster;
      if (!f.note      && o.imdbRating && o.imdbRating !== 'N/A')        f.note      = parseFloat(o.imdbRating);
      if (!f._cast     && o.Actors   && o.Actors   !== 'N/A')            f._cast     = o.Actors;
      if (!f._synopsis && o.Plot     && o.Plot     !== 'N/A')            f._synopsis = o.Plot;
    }
  }
}

function actorsTop3(castStr) {
  if (!castStr || typeof castStr !== 'string') return null;
  const list = castStr.split(',').map(s => s.trim()).filter(Boolean);
  return list.slice(0, 3).join(', ') || null;
}

// ═══════════════════════════════════════════════════════════
// LOAD ALL
// 1. Supabase (source principale)
// 2. programme.json (fallback si Supabase indisponible)
// 3. FILMS_DATA (fallback démo)
// ═══════════════════════════════════════════════════════════
function toHeure(h) {
  if (!h) return '00:00';
  const s = String(h);
  return s.length >= 5 ? s.slice(0, 5) : s; // "11:15:00" → "11:15"
}

function toFrontendFilm(f) {
  return {
    ...f,
    note:    f.imdbRating ?? f.note ?? null,
    _poster: f.poster     ?? null,
    _backdrop: f.backdrop ?? null,
    _cast:   f.cast       ?? null,
    _synopsis: f.synopsis ?? null,
    _trailer: f.trailer   ?? null,
    color:   '#1a1a1a',
    cinema:  f.cinema     || 'Le Comoedia',
    _sd: (f.seances || []).map(s => ({
      h: toHeure(s.heure),
      v: s.version || 'VF',
      date: new Date(s.date + 'T00:00:00'),
      resa_url: s.resa_url || null,
      cinema: f.cinema || 'Le Comoedia',
    })),
  };
}

async function loadFromSupabase() {
  if (!SUPABASE_URL || !SUPABASE_ANON_KEY) return null;
  if (typeof supabase === 'undefined') {
    console.warn('[CinémasLyon] Script Supabase non chargé');
    return null;
  }
  const { createClient } = supabase;
  const sb = createClient(SUPABASE_URL, SUPABASE_ANON_KEY);

  // Ne récupérer que les séances d'aujourd'hui ou à venir : la table contient
  // tout l'historique (>5000 lignes) et l'API REST Supabase plafonne à 1000
  // lignes par défaut — sans ce filtre, les séances récentes sont tronquées.
  const today = new Date();
  const todayISO = `${today.getFullYear()}-${String(today.getMonth()+1).padStart(2,'0')}-${String(today.getDate()).padStart(2,'0')}`;

  const { data, error } = await sb
    .from('seances')
    .select(`
      date,
      heure,
      version,
      resa_url,
      films (
        id,
        titre,
        titre_original,
        annee,
        realisateur,
        duree,
        genres,
        synopsis,
        imdb_id,
        poster,
        backdrop,
        trailer,
        imdb_rating,
        cast,
        source
      ),
      cinemas (name)
    `)
    .gte('date', todayISO)
    .order('date');

  if (error || !data?.length) return null;

  const byKey = {};
  for (const row of data) {
    const film = row.films;
    const cinemaName = row.cinemas?.name || 'Le Comoedia';
    if (!film) continue;
    const key = `${film.id}-${cinemaName}`;
    if (!byKey[key]) {
      byKey[key] = {
        titre: film.titre,
        titreOriginal: film.titre_original,
        annee: film.annee,
        realisateur: film.realisateur,
        duree: film.duree,
        genres: film.genres || [],
        synopsis: film.synopsis,
        imdbId: film.imdb_id,
        poster: film.poster,
        backdrop: film.backdrop,
        trailer: film.trailer,
        imdbRating: film.imdb_rating,
        cast: film.cast,
        source: film.source,
        cinema: cinemaName,
        seances: [],
      };
    }
    byKey[key].seances.push({
      date: row.date,
      heure: row.heure,
      version: row.version,
      resa_url: row.resa_url,
    });
  }

  return Object.values(byKey).map(toFrontendFilm);
}

async function loadFromJson() {
  const res = await fetch('./programme.json');
  if (!res.ok) return null;
  const data = await res.json();
  // Strip resa_url ici, à la frontière du chargeur de repli : le JSON committé
  // fige des liens cotecine dont le D{epoch} encode la date → une semaine sans
  // changement de programme les laisse pointer sur des séances passées
  // (scénario S3). Ce loader est le seul endroit qui *sait* qu'il sert du
  // périmé ; le mapper commun, lui, doit rester agnostique de la provenance.
  return (data.films || []).map(f => toFrontendFilm({
    ...f,
    seances: (f.seances || []).map(s => ({ ...s, resa_url: null })),
  }));
}

async function loadAll() {
  const today = new Date(); today.setHours(0,0,0,0);

  // ── 1. Supabase (source principale) ──
  if (SUPABASE_URL && SUPABASE_ANON_KEY) {
    try {
      const films = await loadFromSupabase();
      if (films?.length) {
        await Promise.all(films.map(enrichFilm));
        console.info(`[CinémasLyon] Supabase chargé — ${films.length} films`);
        return films;
      }
      if (films && films.length === 0) console.info('[CinémasLyon] Supabase vide, fallback programme.json');
    } catch (e) {
      console.warn('[CinémasLyon] Supabase erreur, fallback programme.json:', e?.message || e);
    }
  }

  // ── 2. programme.json (fallback) ──
  try {
    const films = await loadFromJson();
    if (films?.length) {
      await Promise.all(films.map(enrichFilm));
      console.info(`[CinémasLyon] programme.json chargé — ${films.length} films`);
      return films;
    }
  } catch (e) {
    console.warn('[CinémasLyon] programme.json indisponible:', e?.message || e);
  }

  // ── 3. FILMS_DATA (fallback démo) ──
  console.info('[CinémasLyon] Données de démonstration + TMDB/OMDb');
  const films = FILMS_DATA.map(f => ({
    ...f,
    cinema: f.cinema || 'Le Comoedia',
    _sd: f.seances.map(s => ({ ...s, date: addDays(today, s.j) })),
  }));
  await Promise.all(films.map(enrichFilm));
  return films;
}

// Fallback si loadAll retourne vide (évite écran blanc)
function ensureFilms(films) {
  if (films?.length) return films;
  const today = new Date(); today.setHours(0,0,0,0);
  return FILMS_DATA.map(f => ({
    ...f,
    cinema: f.cinema || 'Le Comoedia',
    _sd: f.seances.map(s => ({
      ...s,
      date: addDays(today, s.j),
      cinema: f.cinema || 'Le Comoedia',
    })),
  }));
}

// Supabase peut contenir plusieurs lignes `films` pour un même film (variantes
// de casse — « Eruption »/« ERUPTION » — ou même titre sans imdb_id qui ont
// glissé sous la clé de repli casse-sensible). Elles produisent, pour un même
// (film, cinéma), plusieurs entrées porteuses des mêmes séances → séances
// dédoublées en vue « tous » (les _day se cumulent) et film en double en vue
// filtrée. On fusionne ici, à la frontière du chargement, les entrées de même
// (groupe de film, cinéma), en dédoublonnant les séances (cinéma+date+heure+
// version). Point unique : corrige cartes ET fiche détail d'un coup.
// Deux lignes partagent-elles au moins une séance ? Signature (salle, jour,
// heure) : c'est l'identité que le scraper produit, avant tout enrichissement.
const _seanceCle = s => (s.cinema || '') + '|' + dKey(s.date) + '|' + s.h;
function _partagentUneSeance(a, b) {
  const vues = new Set((a._sd || []).map(_seanceCle));
  return (b._sd || []).some(s => vues.has(_seanceCle(s)));
}

function dedupeFilms(films) {
  const mergeInto = (bag, key, f) => {
    if (!bag[key]) { bag[key] = { ...f, _sd: [...(f._sd || [])] }; return; }
    const m = bag[key];
    m._sd = m._sd.concat(f._sd || []);
    if (!m.imdbId   && f.imdbId)             m.imdbId    = f.imdbId;
    if (!m._poster   && f._poster)          m._poster   = f._poster;
    if (!m._backdrop && f._backdrop)        m._backdrop = f._backdrop;
    if (!m._synopsis && f._synopsis)        m._synopsis = f._synopsis;
    if (!m._cast     && f._cast)            m._cast     = f._cast;
    if (!m._trailer  && f._trailer)         m._trailer  = f._trailer;
    if (!m.note      && f.note)             m.note      = f.note;
    if (!m.genres?.length && f.genres?.length) m.genres = f.genres;
  };

  // Passe 0 — réconciliation des imdb_id. `filmGroupKey` bascule sur le titre
  // quand l'imdb_id manque : une salle qui l'a et une autre qui ne l'a pas
  // produisent donc deux clés différentes pour le MÊME film, et deux lignes
  // dans la liste tous cinémas (« Sous le ciel de Kyoto »).
  // On ne propage que si le titre canonique ne porte qu'UN seul identifiant :
  // deux imdb_id concurrents signalent un appariement douteux, pas un film à
  // recoller — mieux vaut alors ne rien décider.
  const imdbParTitre = {};
  films.forEach(f => {
    if (!f.imdbId) return;
    const k = titreCanon(f.titre);
    (imdbParTitre[k] = imdbParTitre[k] || new Set()).add(f.imdbId);
  });
  films.forEach(f => {
    if (f.imdbId) return;
    const lot = imdbParTitre[titreCanon(f.titre)];
    if (lot && lot.size === 1) f.imdbId = [...lot][0];
  });

  // Passe 1 — fusion par (groupe de film, cinéma). filmGroupKey unifie les
  // variantes de casse via imdb_id (ou le titre normalisé sans imdb).
  const p1 = {};
  films.forEach(f => mergeInto(p1, filmGroupKey(f) + ' @ ' + (f.cinema || ''), f));

  // Passe 2 — rattrape les doublons dus à un mauvais appariement imdb_id : deux
  // lignes du MÊME film au même cinéma avec des imdb_id différents (ex. « La
  // Dernière séance » de Pan Nalin apparié par erreur au classique de 1971).
  // On fusionne sur cinéma + titre normalisé + réalisateur (non vide) ; le
  // réalisateur discrimine les vrais homonymes (les deux « Seule la vie » de
  // réalisateurs différents restent bien deux films distincts).
  // Passe 2 — un même film scrapé existe parfois en PLUSIEURS lignes : la clé
  // d'upsert des films est (titre, annee, realisateur), or l'enrichissement
  // résout parfois un candidat différent d'un run à l'autre. Une année ou un
  // réalisateur qui change crée donc une ligne de plus, et les séances se
  // rattachent à chacune — d'où N entrées de même titre, même salle, portant
  // EXACTEMENT les mêmes séances (« Noise » en triple, « L'Odyssée » de Nolan
  // doublée d'une comédie de 2002…).
  // C'est le partage de SÉANCES qui tranche, pas le réalisateur : ce dernier est
  // précisément le champ que l'enrichissement fait varier, il ne peut pas servir
  // de juge. Deux vrais homonymes, eux, ne passent jamais dans la même salle au
  // même horaire — ils restent donc bien distincts.
  const p2 = {};
  let uid = 0;
  const lots = {};
  Object.values(p1).forEach(f => {
    const k = normalizeTitle(f.titre) + ' @ ' + (f.cinema || '');
    (lots[k] = lots[k] || []).push(f);
  });
  Object.values(lots).forEach(lot => {
    // Le plus RÉCENT mène la fusion : quand l'enrichissement hésite entre
    // homonymes, la salle programme la sortie de l'année, pas celle de 1977.
    // Un vrai classique n'a qu'une ligne, la règle ne le concerne jamais.
    lot.sort((a, b) => (b.annee || 0) - (a.annee || 0));
    const groupes = [];
    lot.forEach(f => {
      const cible = groupes.find(g => _partagentUneSeance(g[0], f));
      if (cible) cible.push(f); else groupes.push([f]);
    });
    groupes.forEach(g => {
      const id = 'lot:' + (uid++);
      g.forEach(f => mergeInto(p2, id, f));
    });
  });

  // Passe 3 — numéro de SALLE capté dans le titre. Le PDF du Comoedia colle
  // parfois la salle au titre (« Lawrence d'Arabie 2 », « Le Monde à L'Envers 1 »)
  // et le film apparaît alors deux fois, avec et sans le chiffre.
  // On ne se fie pas au seul motif « titre + chiffre » — « Evil Dead 2 » est un
  // vrai titre. Le rapprochement n'a lieu que si une ligne du MÊME titre sans le
  // chiffre existe dans la même salle ET partage une séance : deux films
  // différents ne peuvent pas occuper le même créneau.
  const parCanon = {};
  Object.values(p2).forEach(f => {
    parCanon[titreCanon(f.titre) + ' @ ' + (f.cinema || '')] = f;
  });
  Object.entries(p2).forEach(([id, f]) => {
    const m = titreCanon(f.titre).match(/^(.+?) ([1-9]\d?)$/);
    if (!m) return;
    const base = parCanon[m[1] + ' @ ' + (f.cinema || '')];
    if (!base || base === f || !_partagentUneSeance(base, f)) return;
    mergeInto(p2, Object.keys(p2).find(k => p2[k] === base), f);
    delete p2[id];
  });

  // Dédoublonnage final des séances (même cinéma + date + heure + version).
  Object.values(p2).forEach(f => {
    const seen = new Set();
    f._sd = f._sd.filter(s => {
      const k = (s.cinema || '') + '|' + dKey(s.date) + '|' + s.h + '|' + s.v;
      if (seen.has(k)) return false;
      seen.add(k);
      return true;
    });
  });
  return Object.values(p2);
}

// ═══════════════════════════════════════════════════════════
// STATE
// ═══════════════════════════════════════════════════════════
let allFilms = [];
// Position de scroll de la liste, mémorisée à l'ouverture d'une fiche : quand la
// fiche s'ouvre, .main passe en display:none → la page se réduit à 100vh et le
// scroll window retombe à 0. On le restaure à la fermeture (closeDetail).
let _listScrollY = 0;
let selDate  = (() => { const d=new Date(); d.setHours(0,0,0,0); return d; })();
let filtreCinema = 'tous';
let viewMode = 'jour';      // 'jour' (1J) | 'semaine' (7J)
let compactView = false;    // false = détaillée, true = liste
let currentTab = 'seances'; // 'seances' | 'events'

const SHORT_CINEMA = {
  'Le Comoedia':       'Comédia',
  'Lumière Terreaux':  'Terreaux',
  'Lumière Bellecour': 'Bellecour',
  'Lumière Fourmi':    'Fourmi',
  'Le Zola':           'Zola',
};

const CINEMA_FILTERS = [
  { id: 'tous',               label: 'Tous les cinémas' },
  { id: 'Le Comoedia',        label: 'Le Comoedia' },
  { id: 'Lumière Terreaux',   label: 'Lumière Terreaux' },
  { id: 'Lumière Bellecour',  label: 'Lumière Bellecour' },
  { id: 'Lumière Fourmi',     label: 'Lumière Fourmi' },
  { id: 'Le Zola',            label: 'Le Zola' },
];
const CINEMA_SHORT = {
  'tous':               'Les cinés',
  'Le Comoedia':        'Comoedia',
  'Lumière Terreaux':   'L. Terreaux',
  'Lumière Bellecour':  'L. Bellecour',
  'Lumière Fourmi':     'L. Fourmi',
  'Le Zola':            'Zola',
};

function getCinemaSectionLabel(cinema) {
  if (!cinema) return '';
  if (cinema.startsWith('Lumière')) {
    const short = (SHORT_CINEMA[cinema] || cinema.replace('Lumière ','')).toLowerCase();
    return 'LUMIÈRE <em>' + short + '</em>';
  }
  if (cinema === 'Le Zola') return 'LE ZOLA';
  return 'COMÉDIA';
}

function buildCinemaBar() {
  const el = document.getElementById('cinemaBar');
  if (!el) return;
  const nCines = CINEMA_FILTERS.length - 1;
  const pillLabel = c => c.id === 'tous' ? `Les ${nCines} cinémas` : c.label;
  el.innerHTML = CINEMA_FILTERS.map(c =>
    `<button class="c-pill${filtreCinema===c.id?' active':''}" onclick="setCinema('${esc(c.id)}')">${escHtml(pillLabel(c))}</button>`
  ).join('');
  const label = document.getElementById('mobileCinemaLabel');
  if (label) label.textContent = CINEMA_SHORT[filtreCinema] || 'Cinéma';
  const dropdown = document.getElementById('mobileCinemaDropdown');
  if (dropdown) {
    dropdown.innerHTML = CINEMA_FILTERS.map(c =>
      `<button class="mv-opt${filtreCinema===c.id?' active':''}" onclick="setCinema('${esc(c.id)}');closeMobileCinemaPicker()">${escHtml(pillLabel(c))}</button>`
    ).join('');
  }
  if (window._updateStripArrows) window._updateStripArrows();
}

function setCinema(cinema) {
  filtreCinema = cinema;
  buildCinemaBar();
  buildPills(allFilms);
  renderFilms(allFilms);
  if (currentTab === 'events') {
    evSelIdx = 0;
    // Le mois courant peut ne plus avoir d'évènement dans cette salle.
    const dispo = evMoisDispos();
    if (dispo.length && !dispo.includes(evMois)) evMois = dispo[0];
    renderEvents();
  }
  pushRoute();
}

function setViewMode(mode) {
  viewMode = mode;
  document.getElementById('btnViewJour').classList.toggle('active', mode==='jour');
  document.getElementById('btnViewSemaine').classList.toggle('active', mode==='semaine');
  syncToolbar();
  buildPills(allFilms);
  renderFilms(allFilms);
  pushRoute();
}

function setCompactView(compact) {
  compactView = compact;
  document.getElementById('btnViewStandard').classList.toggle('active', !compact);
  document.getElementById('btnViewCompact').classList.toggle('active', compact);
  if (!compact && viewMode === 'semaine') {
    viewMode = 'jour';
    document.getElementById('btnViewJour').classList.add('active');
    document.getElementById('btnViewSemaine').classList.remove('active');
  }
  if (compact && !document.getElementById('btnViewJour').classList.contains('active')
             && !document.getElementById('btnViewSemaine').classList.contains('active')) {
    document.getElementById('btnViewJour').classList.add('active');
  }
  syncToolbar();
  buildPills(allFilms);
  renderFilms(allFilms);
  pushRoute();
}

// Affiche/masque les groupes de la toolbar selon l'onglet et la vue :
// - onglet Évènements : ni date, ni vue, ni période
// - vue Liste : le segment 1J/7J apparaît
// Le sélecteur de date reste visible en 7J (évite le layout jumpy) ; y choisir
// une date bascule sur la vue 1J (voir pickDay/navDay).
function syncToolbar() {
  const isSeances = currentTab === 'seances';
  document.getElementById('dateGroup').classList.toggle('hidden', !isSeances);
  document.getElementById('viewSeg').classList.toggle('hidden', !isSeances);
  // Les deux modes n'ont pas le même sélecteur temporel : slider 7 jours côté
  // Séances, sélecteur de mois côté Évènements. Le composant change avec le mode.
  document.getElementById('monthGroup').classList.toggle('hidden', isSeances);
  // Le conteneur, pas la barre seule : sinon ses flèches survivent en mode Séances.
  document.getElementById('evTypeWrap').classList.toggle('hidden', isSeances);
  document.getElementById('rangeWrap').classList.toggle('show', isSeances && compactView);
  // Re-mesure APRÈS le changement de visibilité : un conteneur masqué mesure 0,
  // et les flèches resteraient cachées au chargement.
  if (window._updateTypeArrows) window._updateTypeArrows();
  // En 7J la date ne guide plus l'affichage : état inactif (mais toujours cliquable)
  document.getElementById('dayBtn').classList.toggle('inactive', viewMode === 'semaine');
}

function toggleMobileCinemaPicker(e) {
  e.stopPropagation();
  const picker = document.getElementById('mobileCinemaPicker');
  const dropdown = document.getElementById('mobileCinemaDropdown');
  const isOpen = !dropdown.classList.contains('hidden');
  if (isOpen) { closeMobileCinemaPicker(); return; }
  closeBurger();
  dropdown.classList.remove('hidden');
  picker.classList.add('open');
  document.getElementById('mobileCinemaBtn').setAttribute('aria-expanded','true');
  setTimeout(() => document.addEventListener('click', closeMobileCinemaPicker, {once:true}), 0);
}

function closeMobileCinemaPicker() {
  const picker = document.getElementById('mobileCinemaPicker');
  const dropdown = document.getElementById('mobileCinemaDropdown');
  if (!picker || !dropdown) return;
  dropdown.classList.add('hidden');
  picker.classList.remove('open');
  document.getElementById('mobileCinemaBtn').setAttribute('aria-expanded','false');
}

function toggleBurger(e) {
  e.stopPropagation();
  const dropdown = document.getElementById('burgerDropdown');
  const isOpen = !dropdown.classList.contains('hidden');
  if (isOpen) { closeBurger(); return; }
  closeMobileCinemaPicker();
  dropdown.classList.remove('hidden');
  document.getElementById('burgerBtn').setAttribute('aria-expanded','true');
  setTimeout(() => document.addEventListener('click', closeBurger, {once:true}), 0);
}

function closeBurger() {
  const dropdown = document.getElementById('burgerDropdown');
  if (!dropdown) return;
  dropdown.classList.add('hidden');
  document.getElementById('burgerBtn').setAttribute('aria-expanded','false');
}

function openAbout()  { document.getElementById('aboutOverlay').classList.remove('hidden'); }
function closeAbout() { document.getElementById('aboutOverlay').classList.add('hidden'); }
document.addEventListener('keydown', e => {
  if (e.key === 'Escape') closeAbout();
});

// ═══════════════════════════════════════════════════════════
// DATE PILLS
// ═══════════════════════════════════════════════════════════
const JOURS_SEMAINE = ['Mer','Jeu','Ven','Sam','Dim','Lun','Mar'];

function getDaysUntilNextTuesday() {
  const today = new Date(); today.setHours(0,0,0,0);
  const dow = today.getDay();
  const daysToTuesday = dow <= 2 ? 2 - dow : 9 - dow;
  const days = [];
  for (let i = 0; i <= daysToTuesday; i++) days.push(addDays(today, i));
  return days;
}

function updateDayButton() {
  const today = new Date(); today.setHours(0,0,0,0);
  const isToday = sameDay(selDate, today);
  const label = isToday ? 'AUJ ' + selDate.getDate() : JOURS[selDate.getDay()].toUpperCase() + ' ' + selDate.getDate();
  const el = document.getElementById('dayBtnLabel');
  if (el) el.textContent = label;
  // Flèches visibles seulement si pertinentes (bornes : aujourd'hui → mardi de fin de semaine)
  const days = getDaysUntilNextTuesday();
  const lastDay = days[days.length - 1];
  const prevBtn = document.getElementById('dayNavPrev');
  const nextBtn = document.getElementById('dayNavNext');
  if (prevBtn) prevBtn.classList.toggle('show', !isToday);
  if (nextBtn) nextBtn.classList.toggle('show', !sameDay(selDate, lastDay));
}

function buildDayDropdown() {
  const el = document.getElementById('dayDropdown');
  if (!el) return;
  const days = getDaysUntilNextTuesday();
  const today = new Date(); today.setHours(0,0,0,0);
  el.innerHTML = days.map(d => {
    const isToday = sameDay(d, today);
    const isSel = sameDay(d, selDate);
    const label = isToday ? 'Aujourd\'hui' : d.toLocaleDateString('fr-FR', { weekday:'long', day:'numeric', month:'long' });
    return `<div class="day-dropdown-item${isSel?' active':''}" data-day="${dKey(d)}" onclick="pickDay('${dKey(d)}')">
      <span class="d-num">${d.getDate()}</span>
      <span>${label}</span>
    </div>`;
  }).join('');
}

function pickDay(dayKey) {
  const [y,m,d] = dayKey.split('-').map(Number);
  selDate = new Date(y, m-1, d);
  document.getElementById('dayDropdown').classList.add('hidden');
  // Choisir une date depuis la vue 7J bascule sur la vue 1J au bon jour
  if (viewMode === 'semaine') { setViewMode('jour'); return; }
  updateDayButton();
  buildDayDropdown();
  renderFilms(allFilms);
  pushRoute();
}

function toggleDayDropdown() {
  const dd = document.getElementById('dayDropdown');
  dd.classList.toggle('hidden');
  if (!dd.classList.contains('hidden')) {
    buildDayDropdown();
    // Position fixe sous le bouton (le dropdown vit dans une barre qui peut scroller)
    const r = document.getElementById('dayBtn').getBoundingClientRect();
    dd.style.top = (r.bottom + 8) + 'px';
    dd.style.left = Math.max(8, Math.min(r.left, window.innerWidth - 236)) + 'px';
  }
}

function navDay(delta) {
  const today = new Date(); today.setHours(0,0,0,0);
  const next = addDays(selDate, delta);
  if (next < today) return;
  selDate = next;
  // Naviguer au jour depuis la vue 7J bascule sur la vue 1J
  if (viewMode === 'semaine') { setViewMode('jour'); return; }
  updateDayButton();
  renderFilms(allFilms);
  pushRoute();
}

document.addEventListener('click', e => {
  const dd = document.getElementById('dayDropdown');
  const wrap = document.querySelector('.day-selector-wrap');
  // Le dropdown vit hors de la nav (cf. markup) : tester les deux conteneurs.
  if (dd && wrap && !wrap.contains(e.target) && !dd.contains(e.target)) dd.classList.add('hidden');
});

// Bordure spotlight : suit la souris sur la carte survolée (délégation → survit
// aux re-rendus de la liste). --mx/--my = position du curseur relative à la carte.
document.addEventListener('pointermove', e => {
  const card = e.target.closest && e.target.closest('.film-card');
  if (!card) return;
  const r = card.getBoundingClientRect();
  card.style.setProperty('--mx', (e.clientX - r.left) + 'px');
  card.style.setProperty('--my', (e.clientY - r.top) + 'px');
}, { passive: true });

// Fermer la fiche film avec Échap
document.addEventListener('keydown', e => {
  if (e.key === 'Escape' && document.body.classList.contains('detail-open')) closeDetail();
});

function buildPills(films) {
  updateDayButton();
}

// ═══════════════════════════════════════════════════════════
// RENDER HELPERS
// ═══════════════════════════════════════════════════════════
function getRowsForDate(films, displayDate) {
  const today = new Date(); today.setHours(0,0,0,0);
  const isTod = sameDay(displayDate, today);
  let rows = films
    .map(f => {
      if (filtreCinema !== 'tous' && f.cinema !== filtreCinema) return null;
      let sd = f._sd.filter(s => sameDay(s.date, displayDate));
      if (!sd.length) return null;
      sd.sort((a,b) => a.h.localeCompare(b.h));
      return {...f, _day: sd};
    })
    .filter(Boolean);
  if (filtreCinema === 'tous') {
    const merged = {};
    rows.forEach(row => {
      const key = filmGroupKey(row);
      if (!key || key === 'titre:') return;
      if (!merged[key]) merged[key] = { ...row };
      else {
        const m = merged[key];
        m._day = [...m._day, ...row._day];
        m._day.sort((a,b) => a.h.localeCompare(b.h));
        if (!m._poster && row._poster) m._poster = row._poster;
        if (!m._backdrop && row._backdrop) m._backdrop = row._backdrop;
        if (!m._synopsis && row._synopsis) m._synopsis = row._synopsis;
        if (!m._cast && row._cast) m._cast = row._cast;
        if (!m._trailer && row._trailer) m._trailer = row._trailer;
        if (!m.note && row.note) m.note = row.note;
      }
    });
    rows = Object.values(merged);
  }
  if (isTod) {
    // Aujourd'hui : trier par proximité de la PROCHAINE séance (la plus proche
    // de l'heure courante en haut). Les films dont toutes les séances du jour
    // sont passées (`_nextUp === null`) sont relégués en bas — le rendu insère
    // une mention avant eux.
    rows.forEach(r => { const up = r._day.find(s => !isPast(s.h)); r._nextUp = up ? up.h : null; });
    rows.sort((a,b) => {
      const ap = a._nextUp === null, bp = b._nextUp === null;
      if (ap !== bp) return ap ? 1 : -1;                         // films sans séance restante en bas
      if (!ap) return a._nextUp.localeCompare(b._nextUp);        // à venir : par prochaine séance
      return a._day[0].h.localeCompare(b._day[0].h);             // passés : par 1re séance
    });
  } else {
    rows.forEach(r => { r._nextUp = r._day[0].h; });             // jours futurs : tout est à venir
    rows.sort((a,b) => a._day[0].h.localeCompare(b._day[0].h));
  }
  return rows;
}

// ═══════════════════════════════════════════════════════════
// RENDER FILM CARDS (standard)
// ═══════════════════════════════════════════════════════════
function renderFilmsStandard(films, displayDate, opts) {
  opts = opts || {};
  const forcedDate = opts.forcedDate;
  const append = opts.append;
  const today = new Date(); today.setHours(0,0,0,0);
  const isTod = sameDay(displayDate, today);
  const rows = getRowsForDate(films, displayDate);
  const container = document.getElementById('filmList');

  if (!rows.length && isTod && !forcedDate) {
    const tomorrow = addDays(today, 1);
    const tomorrowLabel = tomorrow.toLocaleDateString('fr-FR', {weekday:'long', day:'numeric', month:'long'});

    // Mettre à jour la pill "Auj" visuellement
    document.getElementById('ctxDate').textContent =
      today.toLocaleDateString('fr-FR', {weekday:'long', day:'numeric', month:'long'});
    document.getElementById('ctxCount').textContent = '0 séance';

    container.innerHTML = `
      <div class="empty-day">
        <div class="empty-day-icon">🎬</div>
        <div class="empty-day-title">Plus de séances aujourd'hui</div>
        <div class="empty-day-sub">Toutes les projections du jour sont terminées.<br>Voici le programme de demain.</div>
        <button class="empty-day-btn" onclick="jumpToTomorrow()">
          <svg width="14" height="14" viewBox="0 0 14 14" fill="none"><path d="M7 1v6l4 2" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/><circle cx="7" cy="7" r="6" stroke="currentColor" stroke-width="1.5"/></svg>
          ${tomorrowLabel}
        </button>
      </div>`;

    renderFilmsStandard(films, tomorrow, { append: true });
    container.classList.remove('hidden');
    return;
  }

  if (!rows.length) {
    document.getElementById('ctxDate').textContent =
      displayDate.toLocaleDateString('fr-FR', {weekday:'long', day:'numeric', month:'long'});
    document.getElementById('ctxCount').textContent = '0 séance';
    if (!append) {
      container.innerHTML = `<div style="padding:56px 20px;text-align:center;color:var(--text-3);font-size:var(--fs-md);font-style:italic;font-family:'Playfair Display',serif">Aucune séance programmée ce jour.</div>`;
      container.classList.remove('hidden');
    }
    return;
  }

  if (!append) {
    document.getElementById('ctxDate').textContent =
      displayDate.toLocaleDateString('fr-FR', {weekday:'long', day:'numeric', month:'long'});
    document.getElementById('ctxCount').textContent =
      `${rows.length} film${rows.length>1?'s':''} · ${rows.reduce((n,f)=>n+f._day.length,0)} séances`;
  }

  // Séparateur inséré une fois, avant le 1er film sans séance restante ce jour.
  let pastShown = false;
  const pastDivider = '<div class="list-divider"><span>Les films suivants n\'ont plus de séance aujourd\'hui</span></div>';
  const cardsHtml = rows.map(film => {
    const poster   = film._poster || POSTER_FALLBACK;
    const meta     = [(film.genres||[])[0], film.annee, film.duree ? film.duree + 'min' : null].filter(Boolean).join(' · ');
    const actors   = actorsTop3(film._cast);
    let slotRows;
    if (filtreCinema === 'tous') {
      // Mode multi-cinémas : grouper par cinéma, version inline sur le bouton
      const byCinema = {};
      film._day.forEach(s => {
        const c = s.cinema || film.cinema || '';
        if (!byCinema[c]) byCinema[c] = [];
        byCinema[c].push(s);
      });
      slotRows = Object.entries(byCinema).map(([cinema, seances]) => {
        const label = SHORT_CINEMA[cinema] || cinema;
        const btns = seances.map(s => {
          const soon = isTod && isSoon(s.h);
          const past = isTod && isPast(s.h);
          const cls = past ? 'past' : (soon ? 'soon' : '');
          return cardSlotHtml(s, cls, s.v, film, label);
        }).join('');
        return '<div class="card-slot-row"><div class="card-cinema-chip">' + escHtml(label) + '</div>' + btns + '</div>';
      }).join('');
    } else {
      // Mode cinéma unique : grouper par version (comportement actuel)
      const byVer = {};
      film._day.forEach(s => {
        if (!byVer[s.v]) byVer[s.v] = [];
        byVer[s.v].push(s);
      });
      const verOrder = ['VOSTFR','VF','VO','VFST'];
      slotRows = verOrder.filter(v => byVer[v]).map(v => {
        const seances = byVer[v];
        const btns = seances.map(s => {
          const soon = isTod && isSoon(s.h);
          const past = isTod && isPast(s.h);
          const cls = past ? 'past' : (soon ? 'soon' : '');
          return cardSlotHtml(s, cls, v, film, null);
        }).join('');
        return '<div class="card-slot-row">' + btns + '</div>';
      }).join('');
    }

    const card = `<div class="film-card fade" data-t="${escAttr(film.titre)}" onclick="openFilm('${esc(film.titre)}')">
      <div class="card-poster-wrap">
        <img class="card-poster" src="${poster}" alt="Affiche — ${escAttr(film.titre)}" loading="lazy" onerror="this.src='${POSTER_FALLBACK}'" />
      </div>
      <div class="card-body">
        <div class="card-header">
          <div class="card-title">${film.titre}</div>
          <div class="card-meta">${meta}</div>
          ${film.realisateur ? `<div class="card-director">Par ${escHtml(film.realisateur)}</div>` : ''}
          ${actors ? `<div class="card-cast">Avec ${escHtml(actors)}</div>` : ''}
        </div>
      </div>
      <div class="card-slots">${slotRows}</div>
    </div>`;
    if (isTod && !pastShown && film._nextUp === null) { pastShown = true; return pastDivider + card; }
    return card;
  }).join('');

  if (append) {
    container.innerHTML += cardsHtml;
  } else {
    container.innerHTML = cardsHtml;
    container.classList.remove('hidden');
  }
}

function renderCompactList(films, displayDate) {
  const today = new Date(); today.setHours(0,0,0,0);
  const isTod = sameDay(displayDate, today);
  const rows = getRowsForDate(films, displayDate);
  const container = document.getElementById('compactList');

  if (!rows.length) {
    container.innerHTML = `<div style="padding:32px 20px;text-align:center;color:var(--text-3);font-size:var(--fs-md);font-style:italic;font-family:'Playfair Display',serif">Aucune séance programmée ce jour.</div>`;
    container.classList.remove('compact-week','hidden');
    return;
  }

  container.classList.remove('compact-week');
  const byCinema = {};
  rows.forEach(f => {
    f._day.forEach(s => {
      const c = s.cinema || f.cinema || '';
      if (!byCinema[c]) byCinema[c] = [];
      byCinema[c].push({ film: f, s });
    });
  });
  const cinemaOrder = ['Le Comoedia','Lumière Terreaux','Lumière Bellecour','Lumière Fourmi'];
  const cinemas = cinemaOrder.filter(c => byCinema[c]).concat(Object.keys(byCinema).filter(c => !cinemaOrder.includes(c)));

  let html = '';
  cinemas.forEach(cinema => {
    const items = byCinema[cinema];
    const byFilm = {};
    items.forEach(({ film, s }) => {
      const key = normalizeTitle(film.titre);
      if (!byFilm[key]) byFilm[key] = { film, times: [] };
      byFilm[key].times.push(s);
    });
    const filmRows = Object.values(byFilm).map(({ film, times }) => {
      times.sort((a,b) => a.h.localeCompare(b.h));
      const timesStr = times.map(s => formatTimeCompact(s.h)).join(' · ');
      return `<div class="compact-row" onclick="openFilm('${esc(film.titre)}')" data-t="${escAttr(film.titre)}" data-poster="${escAttr(film._poster||'')}">
        <div class="compact-title">${escHtml(film.titre.toUpperCase())}</div>
        <div class="compact-poster-slot"></div>
        <div class="compact-times">${escHtml(timesStr)}</div>
      </div>`;
    }).join('');
    html += `<div class="compact-section">
      <div class="compact-section-header">${getCinemaSectionLabel(cinema)}</div>
      ${filmRows}
    </div>`;
  });
  container.innerHTML = html;
  container.classList.remove('hidden');
}

function renderFilmsWeek(films) {
  const today = new Date(); today.setHours(0,0,0,0);
  const { days } = getWeekBounds(today);
  const visibleDays = days.filter(d => d >= today);
  const container = document.getElementById('filmList');
  let html = '';
  visibleDays.forEach(d => {
    const rows = getRowsForDate(films, d);
    const isTod = sameDay(d, today);
    const dayLabel = isTod ? "Aujourd'hui" : d.toLocaleDateString('fr-FR', {weekday:'long', day:'numeric', month:'short'});
    html += `<div class="week-day-section" id="day-${dKey(d)}">
      <div class="week-day-header${isTod?' today':''}">${dayLabel}</div>`;
    if (!rows.length) {
      html += `<div style="padding:12px 0;color:var(--text-3);font-size:var(--fs-sm);font-style:italic">Aucune séance.</div>`;
    } else {
      const cardsHtml = rows.map(film => {
        const poster = film._poster || POSTER_FALLBACK;
        const meta = [(film.genres||[])[0], film.annee, film.duree ? film.duree + 'min' : null].filter(Boolean).join(' · ');
        const actors = actorsTop3(film._cast);
        let slotRows;
        if (filtreCinema === 'tous') {
          const byCinema = {};
          film._day.forEach(s => {
            const c = s.cinema || film.cinema || '';
            if (!byCinema[c]) byCinema[c] = [];
            byCinema[c].push(s);
          });
          slotRows = Object.entries(byCinema).map(([cinema, seances]) => {
            const label = SHORT_CINEMA[cinema] || cinema;
            const btns = seances.map(s => {
              const soon = isTod && isSoon(s.h);
              const past = isTod && isPast(s.h);
              const cls = past ? 'past' : (soon ? 'soon' : '');
              return cardSlotHtml(s, cls, s.v, film, label);
            }).join('');
            return '<div class="card-slot-row"><div class="card-cinema-chip">' + escHtml(label) + '</div>' + btns + '</div>';
          }).join('');
        } else {
          const byVer = {};
          film._day.forEach(s => { if (!byVer[s.v]) byVer[s.v] = []; byVer[s.v].push(s); });
          const verOrder = ['VOSTFR','VF','VO','VFST'];
          slotRows = verOrder.filter(v => byVer[v]).map(v => {
            const btns = byVer[v].map(s => {
              const soon = isTod && isSoon(s.h);
              const past = isTod && isPast(s.h);
              const cls = past ? 'past' : (soon ? 'soon' : '');
              return cardSlotHtml(s, cls, v, film, null);
            }).join('');
            return '<div class="card-slot-row">' + btns + '</div>';
          }).join('');
        }
        return `<div class="film-card fade" data-t="${escAttr(film.titre)}" onclick="openFilm('${esc(film.titre)}')">
          <div class="card-poster-wrap"><img class="card-poster" src="${poster}" alt="" loading="lazy" onerror="this.src='${POSTER_FALLBACK}'" /></div>
          <div class="card-body">
            <div class="card-header"><div class="card-title">${film.titre}</div><div class="card-meta">${meta}</div>${film.realisateur ? `<div class="card-director">Par ${escHtml(film.realisateur)}</div>` : ''}${actors ? `<div class="card-cast">Avec ${escHtml(actors)}</div>` : ''}</div>
          </div>
          <div class="card-slots">${slotRows}</div>
        </div>`;
      }).join('');
      html += `<div class="week-day-films">${cardsHtml}</div>`;
    }
    html += '</div>';
  });
  container.innerHTML = html;
  container.classList.remove('hidden');
}

function renderCompactWeek(films) {
  const today = new Date(); today.setHours(0,0,0,0);
  const { days } = getWeekBounds(today);
  const visibleDays = days.filter(d => d >= today);
  const container = document.getElementById('compactList');
  const N = visibleDays.length;
  const firstCol = window.innerWidth < 600 ? '170px' : '200px';
  const COLS = `${firstCol} repeat(${N}, minmax(110px, 1fr))`;
  const cinemaOrder = ['Le Comoedia','Lumière Terreaux','Lumière Bellecour','Lumière Fourmi'];

  // ── Build data: { cinema → { filmKey → { film, days: { dKey → seances[] } } } } ──
  const cinemaMap = {}; // cinema → Map<filmKey, { film, dayMap }>
  visibleDays.forEach(d => {
    const k = dKey(d);
    const rows = getRowsForDate(films, d);
    rows.forEach(f => {
      const cinema = f.cinema || '';
      if (!cinemaMap[cinema]) cinemaMap[cinema] = new Map();
      const fk = normalizeTitle(f.titre);
      if (!cinemaMap[cinema].has(fk)) cinemaMap[cinema].set(fk, { film: f, dayMap: {} });
      cinemaMap[cinema].get(fk).dayMap[k] = f._day.map(s => ({ h: s.h, v: s.v }));
    });
  });

  const cinemas = cinemaOrder.filter(c => cinemaMap[c])
    .concat(Object.keys(cinemaMap).filter(c => !cinemaOrder.includes(c)));

  if (!cinemas.length) {
    container.innerHTML = `<div style="padding:32px 20px;text-align:center;color:var(--text-3);font-size:var(--fs-md);font-style:italic;font-family:'Playfair Display',serif">Aucune séance cette semaine.</div>`;
    container.classList.remove('compact-week','hidden');
    return;
  }

  // ── Day headers ──
  let html = `<div class="cw-grid" style="grid-template-columns:${COLS}">`;
  html += `<div class="cw-corner"></div>`;
  visibleDays.forEach(d => {
    const isTod = sameDay(d, today);
    const label = d.toLocaleDateString('fr-FR', {weekday:'short', day:'2-digit', month:'2-digit'}).toUpperCase();
    html += `<div class="cw-day-head${isTod?' today':''}" id="day-${dKey(d)}">${label}</div>`;
  });

  // ── Cinema groups + film rows ──
  cinemas.forEach(cinema => {
    const filmEntries = [...cinemaMap[cinema].values()];

    // Cinema header row
    html += `<div class="cw-cinema-label">${getCinemaSectionLabel(cinema)}</div>`;
    for (let i = 0; i < N; i++) html += `<div class="cw-cinema-spacer"></div>`;

    // Film rows
    filmEntries.forEach(({ film, dayMap }) => {
      const isTod = true; // used below for past/soon per-day
      html += `<div class="cw-film-label" onclick="openFilm('${esc(film.titre)}')" data-t="${escAttr(film.titre)}" data-poster="${escAttr(film._poster||'')}">${escHtml(film.titre)}</div>`;
      visibleDays.forEach(d => {
        const k = dKey(d);
        const todayDay = sameDay(d, today);
        const seances = dayMap[k] || [];
        if (!seances.length) {
          html += `<div class="cw-times" onclick="openFilm('${esc(film.titre)}')"></div>`;
        } else {
          seances.sort((a,b) => a.h.localeCompare(b.h));
          const lines = seances.map(s => {
            const past = todayDay && isPast(s.h);
            const soon = todayDay && isSoon(s.h);
            const cls = past ? ' t-past' : (soon ? ' t-soon' : '');
            return `<span class="${cls}">${s.h}</span>`;
          }).join('\n');
          html += `<div class="cw-times has-time" onclick="openFilm('${esc(film.titre)}')">${lines}</div>`;
        }
      });
    });
  });

  html += `</div>`;
  container.innerHTML = html;
  container.classList.add('compact-week');
  container.classList.remove('hidden');
}

function renderFilms(films) {
  const filmListEl = document.getElementById('filmList');
  const compactListEl = document.getElementById('compactList');
  filmListEl.classList.add('hidden');
  compactListEl.classList.add('hidden');
  document.getElementById('compactPosterTooltip')?.classList.remove('visible');

  const today = new Date(); today.setHours(0,0,0,0);
  if (viewMode === 'semaine') {
    document.getElementById('ctxDate').textContent =
      'Semaine ' + today.toLocaleDateString('fr-FR', {weekday:'long', day:'numeric', month:'long'});
    const { days } = getWeekBounds(today);
    const visibleDays = days.filter(d => d >= today);
    const totalSeances = visibleDays.reduce((n, d) => n + getRowsForDate(films, d).reduce((m, f) => m + f._day.length, 0), 0);
    document.getElementById('ctxCount').textContent = totalSeances + ' séance' + (totalSeances > 1 ? 's' : '');
    if (compactView) {
      renderCompactWeek(films);
    } else {
      renderFilmsWeek(films);
    }
  } else {
    if (compactView) {
      document.getElementById('ctxDate').textContent =
        selDate.toLocaleDateString('fr-FR', {weekday:'long', day:'numeric', month:'long'});
      const rows = getRowsForDate(films, selDate);
      document.getElementById('ctxCount').textContent =
        rows.length ? `${rows.length} film${rows.length>1?'s':''} · ${rows.reduce((n,f)=>n+f._day.length,0)} séances` : '0 séance';
      renderCompactList(films, selDate);
    } else {
      renderFilmsStandard(films, selDate);
    }
  }
}

function jumpToTomorrow() {
  const today = new Date(); today.setHours(0,0,0,0);
  selDate = addDays(today, 1);
  if (viewMode === 'jour') updateDayButton();
  renderFilms(allFilms);
}

// ═══════════════════════════════════════════════════════════
// DETAIL PANEL
// ═══════════════════════════════════════════════════════════
// ── Transition liste ⇄ fiche : FLIP « élément partagé » ─────────────────────
// Une seule affiche CLONÉE (position:fixed) voyage de la carte vers le bloc
// visuel (et inverse), géométrie + rayon animés (8→40). Une seule image visible
// à la fois → aucune superposition. Desktop uniquement ; dégradation propre
// (mobile / prefers-reduced-motion / API absente / éléments introuvables).
function _reducedMotion() { return window.matchMedia('(prefers-reduced-motion: reduce)').matches; }
function _flipEnabled() {
  // ⚠️ Jamais pendant une restauration depuis l'URL : le FLIP mesure une
  // `.film-card` qui n'existe pas encore au chargement à froid.
  return !_restoring && !_reducedMotion() && window.innerWidth > 820
      && typeof Element.prototype.animate === 'function';
}
let _openFilmTitre = null;

function _visualMorphSource(titre) {
  if (!titre) return null;
  for (const c of document.querySelectorAll('.film-card')) {
    if (c.dataset.t && normalizeTitle(c.dataset.t) === normalizeTitle(titre))
      return c.querySelector('.card-poster');
  }
  return null;
}

// Anime une affiche clonée de `from` vers `to` (position, taille, rayon).
// onDone(clone) est appelé à la fin (le clone n'est PAS retiré automatiquement :
// l'appelant le retire au bon moment, une fois la vraie image révélée).
function _flipVisual(from, to, src, onDone) {
  const clone = document.createElement('img');
  clone.src = src;
  clone.setAttribute('aria-hidden', 'true');
  Object.assign(clone.style, {
    position: 'fixed', margin: '0', objectFit: 'cover', zIndex: '9999',
    pointerEvents: 'none', left: from.rect.left + 'px', top: from.rect.top + 'px',
    width: from.rect.width + 'px', height: from.rect.height + 'px', borderRadius: from.radius,
  });
  document.body.appendChild(clone);
  const kf = (r, radius) => ({
    left: r.left + 'px', top: r.top + 'px', width: r.width + 'px', height: r.height + 'px', borderRadius: radius,
  });
  const anim = clone.animate([kf(from.rect, from.radius), kf(to.rect, to.radius)],
    { duration: 300, easing: 'cubic-bezier(.4,0,.2,1)', fill: 'forwards' });
  const done = () => { if (onDone) onDone(clone); else clone.remove(); };
  anim.onfinish = anim.oncancel = done;
  return clone;
}

function openFilm(titre) {
  // Mémoriser la position de la liste avant que .main ne disparaisse (sauf si une
  // fiche est déjà ouverte : on ne veut pas écraser la position réelle par 0 —
  // ni pendant une restauration depuis l'URL, où le scroll ne veut rien dire).
  if (!document.body.classList.contains('detail-open') && !_restoring) _listScrollY = window.scrollY;
  // Ouverture depuis l'onglet Évènements : le panneau y est masqué par swTab.
  document.getElementById('sidePanel').classList.remove('hidden');
  let film;
  if (filtreCinema === 'tous') {
    // Regrouper par la même clé que getRowsForDate (imdbId si dispo, sinon
    // titre normalisé) pour ne pas fusionner deux vrais homonymes dans le
    // détail. On résout d'abord le film cliqué (la carte ne porte que le titre).
    const clicked = allFilms.find(f => normalizeTitle(f.titre) === normalizeTitle(titre));
    const gk = clicked ? filmGroupKey(clicked) : 'titre:'+normalizeTitle(titre);
    const matches = allFilms.filter(f => filmGroupKey(f) === gk);
    if (matches.length) film = { ...matches[0], _sd: matches.flatMap(f => f._sd) };
    for (const m of matches) {
      if (!film._poster   && m._poster)   film._poster   = m._poster;
      if (!film._backdrop && m._backdrop) film._backdrop = m._backdrop;
      if (!film._synopsis && m._synopsis) film._synopsis = m._synopsis;
      if (!film._cast     && m._cast)     film._cast     = m._cast;
      if (!film._trailer  && m._trailer)  film._trailer  = m._trailer;
      if (!film.note      && m.note)      film.note      = m.note;
      if (!film.genres?.length && m.genres?.length) film.genres = m.genres;
    }
  } else {
    film = allFilms.find(f => f.titre === titre && f.cinema === filtreCinema)
        || allFilms.find(f => f.titre === titre);
  }
  film = film || evFicheSansSeance(titre);
  if (!film) return;

  _openFilmTitre = titre;
  pushRoute();
  const applyOpen = () => {
    document.querySelectorAll('.film-card, .compact-row').forEach(c => c.classList.remove('active'));
    document.querySelectorAll('.film-card, .compact-row').forEach(c => {
      if (c.dataset.t && normalizeTitle(c.dataset.t) === normalizeTitle(titre)) c.classList.add('active');
    });
    renderDetail(film);
    if (window.innerWidth <= 820) {
      const side = document.getElementById('sidePanel');
      side.classList.add('open');
      side.scrollTo(0, 0);
      window.scrollTo(0, 0);
    }
  };

  // FLIP : mesurer l'affiche de la carte AVANT de masquer la liste.
  const cardPoster = _visualMorphSource(titre);
  if (!_flipEnabled() || !cardPoster) { applyOpen(); return; }
  const from = {
    rect: cardPoster.getBoundingClientRect(),
    radius: getComputedStyle(cardPoster).borderRadius,
    src: cardPoster.currentSrc || cardPoster.src,
  };

  applyOpen();   // détail rendu, liste masquée, bloc visuel affiché

  const dvImg = document.querySelector('#detailVisual .dv-img');
  const container = document.getElementById('detailVisual');
  if (!dvImg || !from.rect.width) return;
  const to = { rect: dvImg.getBoundingClientRect(), radius: getComputedStyle(container).borderRadius };
  if (!to.rect.width) return;

  // Masquer la vraie image du bloc le temps du vol (le clone en carte prend le relais).
  dvImg.style.opacity = '0';
  _flipVisual(from, to, from.src, (clone) => {
    // Révéler la vraie image (pleine résolution) une fois chargée, puis retirer le
    // clone — qui reste en place sur le bloc entre-temps (pas de trou).
    const reveal = () => { dvImg.style.opacity = ''; clone.remove(); };
    if (dvImg.complete && dvImg.naturalWidth) reveal();
    else { dvImg.onload = reveal; dvImg.onerror = reveal; setTimeout(reveal, 600); }
  });
}

function closeDetail() {
  // Le FLIP de fermeture vise la carte du film qu'on ferme : retenir son titre
  // AVANT que applyClose ne remette l'état à zéro.
  const titreFerme = _openFilmTitre;
  const applyClose = () => {
    document.getElementById('detailEmpty').classList.remove('hidden');
    document.getElementById('detailContent').classList.add('hidden');
    document.querySelector('.app')?.classList.remove('has-detail');
    document.body.classList.remove('detail-open');
    document.getElementById('sidePanel')?.classList.remove('open');
    document.querySelectorAll('.film-card, .compact-row, .cw-film-label, .cw-times').forEach(c => c.classList.remove('active'));
    // .main redevient visible : forcer le reflow puis restaurer la position de
    // scroll de façon SYNCHRONE. La liste ne remonte pas, et la carte reprend sa
    // place à l'écran → cible correcte du FLIP de fermeture.
    void document.documentElement.offsetHeight;
    window.scrollTo(0, _listScrollY);
    // Le panneau redevient invisible en mode Évènements (il n'y a pas de fiche
    // « vide » à y montrer), et l'URL retombe au niveau 1.
    if (currentTab === 'events') document.getElementById('sidePanel').classList.add('hidden');
    _openEventCle = null;
    _openFilmTitre = null;
    pushRoute();
  };

  const dvImg = document.querySelector('#detailVisual .dv-img');
  const container = document.getElementById('detailVisual');
  if (!_flipEnabled() || !dvImg) { applyClose(); return; }
  // Mesurer le bloc AVANT de fermer (ensuite il passe en display:none).
  const from = {
    rect: dvImg.getBoundingClientRect(),
    radius: getComputedStyle(container).borderRadius,
    src: dvImg.currentSrc || dvImg.src,
  };

  applyClose();   // liste affichée + scroll restauré, détail masqué

  const card = _visualMorphSource(titreFerme);
  if (!card || !from.rect.width) return;
  const to = { rect: card.getBoundingClientRect(), radius: getComputedStyle(card).borderRadius };
  if (!to.rect.width) return;

  card.style.opacity = '0';   // le clone atterrit exactement dessus
  _flipVisual(from, to, from.src, (clone) => { card.style.opacity = ''; clone.remove(); });
}

// Monte une URL image TMDB en pleine résolution pour l'affichage grand format
// de la fiche (bloc visuel + hero) : le chemin TMDB encode la taille (/t/p/w500/…),
// que l'on remplace par /original/. Les vignettes de liste gardent w500 (légères).
// Les URLs non-TMDB (OMDb/Amazon, scraping salles) ne matchent pas → inchangées.
function tmdbHiRes(url) {
  return typeof url === 'string' ? url.replace(/\/t\/p\/w\d+\//, '/t/p/original/') : url;
}

// Repli du bloc visuel : image distante cassée → fallback local + voile 60%.
function visualFallback(img) {
  img.onerror = null;
  img.src = 'assets/visual-fallback.webp';
  if (img.parentNode && !img.parentNode.querySelector('.dv-scrim')) {
    const s = document.createElement('div');
    s.className = 'dv-scrim';
    img.parentNode.appendChild(s);
  }
}

// Bandeau d'un évènement dans la fiche : replié, il dit quoi et quand ; déplié,
// ce qui distingue la séance. Sans rien à déplier, ce n'est qu'une ligne.
function evEncartHtml({ ev, creneaux }, titreFilm) {
  const majuscule = s => s.charAt(0).toUpperCase() + s.slice(1);
  const quand = c => [
    majuscule(new Date(c.date + 'T00:00:00').toLocaleDateString('fr-FR', { weekday:'long', day:'numeric', month:'short' })),
    c.heure && c.heure !== '00:00' ? c.heure : 'horaire à venir',
    SHORT_CINEMA[c.cinema] || c.cinema,
  ].filter(Boolean).join(' · ');
  // Un festival ou un cycle se nomme ; sinon le type suffit.
  const nom = normalizeTitle(ev.titre) !== normalizeTitle(titreFilm) ? ev.titre : EV_TYPE_LABEL[ev.type];
  const texte = evMentionUtile(evTexteSeance(ev));
  const invites = [...new Set(creneaux.map(c => evMentionUtile(c.invite || c.description)).filter(Boolean))]
    .filter(t => !texte.includes(t));
  const autres = creneaux.slice(1).map(quand);
  const detail = invites.map(t => `<p><strong>${escHtml(t)}</strong></p>`).join('')
    + (texte ? `<p>${escHtml(texte)}</p>` : '')
    + (autres.length ? `<p>Aussi : ${autres.map(escHtml).join(' ; ')}</p>` : '');
  const tete = `<span class="d-ev-tete"><span class="d-ev-type">${escHtml(nom)}</span><span>${escHtml(quand(creneaux[0]))}</span></span>`;
  return detail
    ? `<details class="d-ev"><summary>${tete}<svg class="d-ev-chev" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M6 9l6 6 6-6"/></svg></summary><div class="d-ev-detail">${detail}</div></details>`
    : `<div class="d-ev"><div class="d-ev-ligne">${tete}</div></div>`;
}

function renderDetail(film) {
  const poster = film._poster || null;
  const cast   = film._cast    || '';
  const synop  = film._synopsis || film.synopsis;
  const today  = new Date(); today.setHours(0,0,0,0);

  // Évènements du film, annoncés par le bandeau. Les horaires restent neutres.
  let encarts = evEncarts(evData, film.titre, filtreCinema, dKey(today));
  if (!encarts.length && film.seancesHtml) encarts = evEncarts(evData, film.titre, filtreCinema, '');

  // Grouper par jour puis par cinéma (si plusieurs cinémas)
  const byDay = {};
  film._sd.forEach(s => {
    const k = dKey(s.date);
    if (!byDay[k]) byDay[k] = {date:s.date, seances:[]};
    byDay[k].seances.push(s);
  });
  const cinemas = [...new Set(film._sd.map(s => s.cinema).filter(Boolean))];
  const multiCinema = cinemas.length > 1;
  const weekHtml = Object.values(byDay)
    .sort((a,b) => a.date-b.date)
    .map(({date,seances}) => {
      const isTod = sameDay(date,today);
      const lbl = isTod ? "Aujourd'hui" : date.toLocaleDateString('fr-FR',{weekday:'long',day:'numeric',month:'short'});
      let content;
      if (multiCinema) {
        const byCinema = {};
        seances.forEach(s => {
          const c = s.cinema || 'Le Comoedia';
          if (!byCinema[c]) byCinema[c] = [];
          byCinema[c].push(s);
        });
        content = Object.entries(byCinema)
          .sort(([a],[b]) => (SHORT_CINEMA[a]||a).localeCompare(SHORT_CINEMA[b]||b))
          .map(([cinema, sess]) => {
            const short = SHORT_CINEMA[cinema] || cinema;
            const chips = sess.sort((a,b)=>a.h.localeCompare(b.h)).map(s => {
              const past=isTod&&isPast(s.h), soon=isTod&&isSoon(s.h);
              return detailChipHtml(s, past, soon);
            }).join('');
            return `<div class="d-day-row"><span class="d-cine-tag">${short}</span><span class="d-chips">${chips}</span></div>`;
          }).join('');
      } else {
        const chips = seances.sort((a,b)=>a.h.localeCompare(b.h)).map(s => {
          const past=isTod&&isPast(s.h), soon=isTod&&isSoon(s.h);
          return detailChipHtml(s, past, soon);
        }).join('');
        content = `<div class="d-chips">${chips}</div>`;
      }
      return `<div class="d-day"><div class="d-day-lbl">${lbl}</div>${content}</div>`;
    }).join('');

  document.getElementById('detailEmpty').classList.add('hidden');
  document.querySelector('.app').classList.add('has-detail');
  document.body.classList.add('detail-open');
  // Bloc visuel (gauche, desktop) : backdrop/affiche du film, ou fallback + voile 60%.
  // onerror : si l'image distante casse (backdrop TMDB 404), bascule sur le fallback.
  // Bloc visuel = l'AFFICHE (même image que la carte de la liste) → le FLIP fait
  // voyager la même image de la carte vers ce bloc.
  const visSrc = poster || film._backdrop;
  document.getElementById('detailVisual').innerHTML = visSrc
    ? `<img class="dv-img" src="${tmdbHiRes(visSrc)}" alt="" onerror="visualFallback(this)" />`
    : `<img class="dv-img" src="assets/visual-fallback.webp" alt="" /><div class="dv-scrim"></div>`;
  const el = document.getElementById('detailContent');
  el.classList.remove('hidden');
  el.innerHTML = `
    <div class="d-hero fade">
      ${(film._backdrop || poster)
        ? `<img class="d-back ${film._backdrop ? 'sharp' : 'blurred'}" src="${tmdbHiRes(film._backdrop || poster)}" alt="" />`
        : `<div class="d-back-ph" style="background:${film.color}"></div>`}
      <div class="d-back-btn"><div class="d-back-btn-circle" onclick="closeDetail()"><svg width="16" height="16" viewBox="0 0 16 16" fill="none"><path d="M4 4l8 8M12 4l-8 8" stroke="white" stroke-width="1.75" stroke-linecap="round"/></svg></div></div>
      ${film._trailer ? `<a class="d-trailer-btn" href="${film._trailer}" target="_blank" rel="noopener noreferrer"><svg width="16" height="16" viewBox="0 0 16 16" fill="none"><path d="M5 3l9 5-9 5V3z" fill="#201f1d"/></svg>Bande-annonce</a>` : ''}
    </div>
    <div class="d-body fade">
      <div class="d-title-row">
        <div class="d-title">${film.titre}</div>
      </div>
      ${film.titreOriginal && film.titreOriginal !== film.titre ? `<div class="d-orig">${film.titreOriginal}</div>` : ''}
      ${encarts.length ? `<div class="d-evs">${encarts.map(e => evEncartHtml(e, film.titre)).join('')}</div>` : ''}
      <div class="d-crew">
        <div class="d-ci"><span class="lbl">Réalisation</span><span class="val">${film.realisateur ? escHtml(film.realisateur) : '—'}</span></div>
        <div class="d-ci"><span class="lbl">Année</span><span class="val">${film.annee || '—'}</span></div>
        <div class="d-ci"><span class="lbl">Durée</span><span class="val">${film.duree ? film.duree + ' min' : '—'}</span></div>
        ${cast ? `<div class="d-ci d-ci-cast"><span class="lbl">Avec</span><span class="val">${cast}</span></div>` : ''}
      </div>
      ${synop ? `<p class="d-synopsis">${synop}</p>` : ''}
      <div class="d-genres">${(film.genres||[]).map(g=>`<span class="d-genre">${g}</span>`).join('')}</div>
      <div class="d-seances">
      <div class="d-week-head">
        <div class="d-week-lbl">${film.seancesHtml ? 'Séances' : 'Prochaines séances'}</div>
        ${ENABLE_RESA_LINKS && film._sd.some(s => safeResaUrl(s.resa_url)) ? `<div class="d-resa-info"><span class="d-resa-ico">${TICKET_SVG_HINT}</span><span class="d-resa-txt">Pour réserver une séance, cliquer sur l'horaire<span class="d-resa-note">Ne fonctionne pas sur Comoedia.</span></span></div>` : ''}
      </div>
      ${film.seancesHtml || weekHtml}
      </div>
    </div>`;
  ajouterCoulisses(film, el.querySelector('.d-body'));
}

// ═══════════════════════════════════════════════════════════
// COULISSES — équipe, palmarès, genèse et tournage d'un film.
// Données : fiches.json (scripts/essai_fiches.py, lancé par le scraper), joint
// par identifiant IMDb, chargé à la première fiche ouverte. Textes tiers
// (Wikipédia, TMDB, Wikidata) : tout passe par escHtml.
// ═══════════════════════════════════════════════════════════
let fichesPromise = null;
const loadFiches = () => fichesPromise ||= fetch('./fiches.json')
  .then(r => { if (!r.ok) throw new Error(r.status); return r.json(); })
  .then(l => new Map(l.map(f => [f.imdbId, f])))
  .catch(() => { fichesPromise = null; return new Map(); });   // réessaie à la fiche suivante

// Une personne = une ligne, même à deux postes.
function coPersonnes(f) {
  const m = new Map();
  (f.equipe || []).forEach(p => {
    if (!m.has(p.nom)) m.set(p.nom, { ...p, roles: [] });
    m.get(p.nom).roles.push(p.role);
  });
  return [...m.values()];
}
// Une ligne en deux colonnes : la personne et le total de ses récompenses à
// gauche, ses films à droite. Le bouton remplace les films par le détail.
// Sans aucune récompense, le total est celui des nominations.
function coPrix(liste, i) {
  const oeuvres = (liste || []).filter(o => o.top);
  if (!oeuvres.length) return ['', ''];
  const somme = type => oeuvres.filter(o => o.type === type).reduce((s, o) => s + o.total, 0);
  const [n, mot] = somme('recompenses') ? [somme('recompenses'), 'récompense'] : [somme('nominations'), 'nomination'];
  return [`<button type="button" class="co-prix" data-co-prix aria-expanded="false" aria-controls="coPrix${i}">${n} ${mot}${n > 1 ? 's' : ''}</button>`,
    `<div id="coPrix${i}" data-co-detail hidden>${oeuvres.map(coOeuvre).join('')}</div>`];
}
// « 2 récompenses sur Aviator, parmi : … » ; nominations si le film n'a rien gagné.
function coOeuvre(o) {
  const mot = o.type === 'recompenses' ? 'récompense' : 'nomination';
  return `<h4>${o.total} ${mot}${o.total > 1 ? 's' : ''} sur <i>${escHtml(o.oeuvre)}</i>${o.total > o.top.length ? ', parmi' : ''} :</h4>
    <ul>${o.top.map(x => `<li>${escHtml(coMaj(x.nom))}${x.annee ? ' ' + escHtml(x.annee) : ''}</li>`).join('')}</ul>`;
}
const coMaj = t => t.charAt(0).toUpperCase() + t.slice(1);
const coEquipe = f => coPersonnes(f).map((p, i) => {
  const [bouton, detail] = coPrix(p.prix_passes, i);
  const films = p.autres_films?.length ? `<ul data-co-films>${p.autres_films.map(x => `<li>${escHtml(x)}</li>`).join('')}</ul>` : '';
  return `<div class="co-person"><div><small>${escHtml(p.roles.join(' · '))}</small><b>${escHtml(p.nom)}</b>${bouton}</div>
    <div>${films}${detail}</div></div>`;
}).join('');

const CO_TYPES = [['recompenses','Lauréat',''], ['nominations','Nomination','nom'], ['selections','Sélection','nom'], ['autres','Prix / sélection','nom']];
const CO_VISIBLES = 10;
const coLignes = f => CO_TYPES.flatMap(([k, tag, cls]) => (f.palmares?.[k] || []).map(t => ({ t, tag, cls })));
// Couronne de lauriers : gravée dans la marche des récompenses, et en petit
// sur l'onglet « Coulisses ».
// Une branche : une tige en arc et ses feuilles par paires ; l'autre est son miroir.
const CO_BRANCHE = (() => {
  const rad = d => d * Math.PI / 180, R = 8.5;
  const point = a => [12 + R * Math.cos(rad(a)), 12 + R * Math.sin(rad(a))];
  const feuille = (a, biais) => {
    const [x, y] = point(a), sens = a + 90 + biais;
    const cx = x + 1.9 * Math.cos(rad(sens)), cy = y + 1.9 * Math.sin(rad(sens));
    return `<ellipse cx="${cx.toFixed(2)}" cy="${cy.toFixed(2)}" rx="2.2" ry="1" transform="rotate(${sens} ${cx.toFixed(2)} ${cy.toFixed(2)})"/>`;
  };
  const [x0, y0] = point(100), [x1, y1] = point(236);
  return `<path d="M${x0.toFixed(2)} ${y0.toFixed(2)}A${R} ${R} 0 0 1 ${x1.toFixed(2)} ${y1.toFixed(2)}" fill="none" stroke-width="1"/>`
    + [118, 146, 174, 202].map(a => feuille(a, -38) + feuille(a, 38)).join('') + feuille(232, 0);
})();
const coLauriers = (classe, taille, attrs, plus = 0) => `<svg class="${classe}" viewBox="0 0 24 24" width="${taille}" height="${taille}" ${attrs}><g fill="currentColor" stroke="currentColor" stroke-width="${plus}">${CO_BRANCHE}<g transform="matrix(-1 0 0 1 24 0)">${CO_BRANCHE}</g></g></svg>`;
const CO_GRAVURE = coLauriers('co-grave', 50, 'aria-hidden="true"');

// Podium : la hauteur dit le rang (récompense, nomination, sélection), pas la
// quantité. Une rubrique absente ne fait pas monter les suivantes.
function coPodium(p) {
  const marches = [
    [p.total_recompenses, 'récompense', 'or'],
    [p.total_nominations, 'nomination', 'nom'],
    [p.selections?.length, 'sélection', 'sel'],
  ].filter(([n]) => n).map(([n, mot, rang]) => `<div class="co-marche ${rang}"><div class="co-bloc-marche"><div class="co-dessus"></div>
    <div class="co-face">${rang === 'or' ? CO_GRAVURE : ''}<b>${n}</b></div></div><span>${mot}${n > 1 ? 's' : ''}</span></div>`);
  return marches.length ? `<div class="co-podium">${marches.join('')}</div>` : '';
}

// Regroupé par cérémonie (« Oscars 2012 : Meilleur son ») : le titre du groupe
// porte la cérémonie, chaque ligne la catégorie et son type. Un intitulé sans
// « : » reste une ligne seule. Les groupes suivent leur première apparition.
function coGroupes(f) {
  const m = new Map();
  coLignes(f).forEach(({ t, tag, cls }) => {
    const i = t.indexOf(' : ');
    const [ceremonie, categorie] = i > 0 ? [t.slice(0, i), t.slice(i + 3)] : ['', t];
    const cle = ceremonie || t;
    if (!m.has(cle)) m.set(cle, { ceremonie, lignes: [] });
    m.get(cle).lignes.push({ categorie, tag, cls });
  });
  return [...m.values()];
}
function coPalmares(f) {
  const p = f.palmares, nb = coLignes(f).length;
  let n = 0;   // rang de la ligne, tous groupes confondus : 10 visibles d'abord
  const cache = i => i >= CO_VISIBLES ? 'data-co-extra hidden' : '';
  const groupes = coGroupes(f).map(g => {
    const debut = n;
    const lignes = g.lignes.map(l => `<li class="co-award" ${cache(n++)}><span>${escHtml(coMaj(l.categorie))}</span><em class="${l.cls}">${l.tag}</em></li>`).join('');
    return `<div class="co-ceremonie" ${cache(debut)}>${g.ceremonie ? `<h4>${escHtml(g.ceremonie)}</h4>` : ''}<ul>${lignes}</ul></div>`;
  }).join('');
  return `${coPodium(p)}${groupes}
    ${nb > CO_VISIBLES ? `<button type="button" class="co-all" data-co-all aria-expanded="false">Voir les ${nb} lignes</button>` : ''}`;
}

// Un seul bloc : le texte est un récit continu (700 signes au plus), le découper
// en cartes coupait les anecdotes et les citations au milieu.
const coTournage = f => `<article class="co-recit">${escHtml(f.tournage)}</article>`;

function coSources(f) {
  const l = [];
  if (f.equipe?.some(p => p.source === 'TMDB')) l.push('<a href="https://www.themoviedb.org" target="_blank" rel="noopener noreferrer">TMDB</a>');
  l.push('Wikidata');
  if (/^https:\/\/fr\.wikipedia\.org\//.test(f.wikipedia || '') && (f.tournage || f.palmares?.source === 'Wikipédia'))
    l.push(`<a href="${escHtml(f.wikipedia)}" target="_blank" rel="noopener noreferrer">Wikipédia</a> (CC BY-SA)`);
  return `<div class="co-src">Sources : ${l.join(', ')}.</div>`;
}

// Les lauriers signalent, avant d'ouvrir l'onglet, que le film a été
// récompensé (les prix passés de l'équipe ne comptent pas). Traits épaissis :
// l'icône est petite.
const CO_LAURIERS = coLauriers('co-lauriers', 20, 'role="img" aria-label="Film récompensé"', .5);

// Une rubrique vide est omise ; un film sans aucune rubrique n'a pas d'onglets.
function coulissesHtml(f) {
  const blocs = [
    ['Équipe', f.equipe?.length, coEquipe],
    ['Palmarès', coLignes(f).length, coPalmares],
    ['Genèse et tournage', f.tournage, coTournage],
  ].filter(([, plein]) => plein)
   .map(([titre, , rendu]) => `<section class="co-bloc"><h3 class="co-h">${titre}</h3>${rendu(f)}</section>`);
  return blocs.length ? blocs.join('') + coSources(f) : '';
}

// Films ⇄ récompenses : le contenu sortant s'efface, l'entrant apparaît, et ce
// qui suit glisse vers sa nouvelle place (transform seul, pas de hauteur animée).
// L'état voulu est lu sur le bouton : un second clic pendant le fondu l'emporte.
async function coBascule(ligne) {
  const colonne = ligne.lastElementChild;
  const appliquer = () => {
    const ouvert = ligne.querySelector('[data-co-prix]').getAttribute('aria-expanded') === 'true';
    ligne.querySelector('[data-co-detail]').hidden = !ouvert;
    const films = ligne.querySelector('[data-co-films]');
    if (films) films.hidden = ouvert;
  };
  if (matchMedia('(prefers-reduced-motion: reduce)').matches) return appliquer();
  colonne.getAnimations().forEach(a => a.cancel());
  const sortie = colonne.animate({ opacity: [1, 0], transform: ['none', 'translateY(-4px)'] },
    { duration: 220, easing: 'ease-in', fill: 'forwards' });
  try { await sortie.finished; } catch { return; }   // annulée par un nouveau clic
  const suite = [];
  for (let el = ligne; el && el.id !== 'dCoulisses'; el = el.parentElement)
    for (let s = el.nextElementSibling; s; s = s.nextElementSibling) suite.push(s);
  const avant = suite.map(s => s.getBoundingClientRect().top);
  appliquer();
  sortie.cancel();
  suite.forEach((s, i) => {
    const d = avant[i] - s.getBoundingClientRect().top;
    if (d) s.animate({ transform: [`translateY(${d}px)`, 'none'] }, { duration: 480, easing: 'cubic-bezier(.22,1,.36,1)' });
  });
  colonne.animate({ opacity: [0, 1], transform: ['translateY(6px)', 'none'] },
    { duration: 420, delay: 120, easing: 'ease-out', fill: 'backwards' });
}

async function ajouterCoulisses(film, body) {
  if (!film.imdbId || !body) return;
  const fiche = (await loadFiches()).get(film.imdbId);
  if (!fiche || !body.isConnected) return;   // une autre fiche a été ouverte entre-temps
  const html = coulissesHtml(fiche);
  if (!html) return;
  const seances = body.querySelector('.d-seances');
  seances.id = 'dSeances';
  seances.setAttribute('role', 'tabpanel');
  if (!film.seancesHtml) seances.querySelector('.d-week-lbl').classList.add('hidden');   // l'onglet le dit déjà
  seances.insertAdjacentHTML('beforebegin', `<div class="co-tabs" role="tablist">
    <button type="button" role="tab" aria-selected="true" aria-controls="dSeances">Séances</button>
    <button type="button" role="tab" aria-selected="false" aria-controls="dCoulisses">Coulisses${fiche.palmares?.recompenses?.length ? CO_LAURIERS : ''}</button></div>`);
  seances.insertAdjacentHTML('afterend', `<div id="dCoulisses" role="tabpanel" class="hidden">${html}</div>`);

  const barre = body.querySelector('.co-tabs');
  const onglets = [...barre.children];
  barre.addEventListener('click', e => {
    const tab = e.target.closest('[role="tab"]');
    if (!tab) return;
    // Sur mobile c'est .d-body qui défile, sur desktop son parent.
    const scroller = getComputedStyle(body).overflowY === 'auto' ? body : body.closest('.detail-wrap');
    const colle = scroller && barre.getBoundingClientRect().top <= scroller.getBoundingClientRect().top + 1;
    onglets.forEach(o => {
      o.setAttribute('aria-selected', o === tab);
      body.querySelector('#' + o.getAttribute('aria-controls')).classList.toggle('hidden', o !== tab);
    });
    // Barre collée : revenir en tête du panneau qu'on ouvre.
    if (colle) scroller.scrollTop += body.querySelector('#' + tab.getAttribute('aria-controls')).getBoundingClientRect().top - barre.getBoundingClientRect().bottom - 20;
  });
  const coulisses = body.querySelector('#dCoulisses');
  coulisses.addEventListener('click', e => {
    const prix = e.target.closest('[data-co-prix]');
    if (prix) {
      const ouvrir = prix.getAttribute('aria-expanded') === 'false';
      const ligne = prix.closest('.co-person');
      prix.setAttribute('aria-expanded', ouvrir);
      coBascule(ligne);
    }
    const all = e.target.closest('[data-co-all]');
    if (all) {
      const ouvrir = all.getAttribute('aria-expanded') === 'false';
      coulisses.querySelectorAll('[data-co-extra]').forEach(x => x.hidden = !ouvrir);
      all.setAttribute('aria-expanded', ouvrir);
      all.textContent = ouvrir ? 'Replier' : `Voir les ${coLignes(fiche).length} lignes`;
    }
  });
}

// ═══════════════════════════════════════════════════════════
// ÉVÈNEMENTS — état
// Le filtre CINÉMA est partagé avec l'onglet Séances (il persiste au
// basculement) ; le filtre TYPE et le mois sont propres aux évènements et se
// réinitialisent (§8.3 du brief).
// ═══════════════════════════════════════════════════════════
let evData    = [];      // tous les évènements chargés (tous mois confondus)
let evMois    = null;    // 'YYYY-MM' affiché
let filtreType = 'tous';
let evSeeds   = {};      // 'YYYY-MM' → graine de tirage de la sélection
let evResumes = {};      // 'YYYY-MM' → segments du résumé
let evSel     = [];      // sélection tirée pour le périmètre courant
let evSelIdx  = 0;       // carte au centre de l'éventail

const EV_TYPES = [
  { id:'tous',            label:'Tous' },
  { id:'avant_premiere',  label:'Avant-premières' },
  { id:'festival',        label:'Festivals' },
  { id:'rencontre',       label:'Rencontres' },
  { id:'seance_speciale', label:'Séances spéciales' },
];
const EV_TYPE_LABEL = {
  avant_premiere:'Avant-première', rencontre:'Rencontre',
  seance_speciale:'Séance spéciale', festival:'Festival',
};
const EV_FORME_LABEL = {
  festival:'Festival', cycle:'Cycle', retrospective:'Rétrospective', jeune_public:'Jeune public',
};
const MOIS_NOMS = ['janvier','février','mars','avril','mai','juin',
                   'juillet','août','septembre','octobre','novembre','décembre'];

// Icônes du résumé — liste FERMÉE, en SVG inline (le reste du fichier fait
// pareil : aucune webfont à charger, et le modèle ne peut pas inventer un
// pictogramme introuvable ; cf. `EVENT_ICONS` côté scraper).
const EV_ICONS = {
  movie:        '<circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="1.6"/><circle cx="12" cy="7.6" r="1.9"/><circle cx="12" cy="16.4" r="1.9"/><circle cx="7.6" cy="12" r="1.9"/><circle cx="16.4" cy="12" r="1.9"/>',
  festival:     '<path d="M12 3v18M12 3l7 4-7 4"/><path d="M6 21h12"/>',
  jeune_public: '<circle cx="12" cy="12" r="9"/><path d="M9 15c.9.9 1.9 1.3 3 1.3S14.1 15.9 15 15"/><circle cx="9.2" cy="10" r="1"/><circle cx="14.8" cy="10" r="1"/>',
  musique:      '<circle cx="7" cy="17.5" r="2.5"/><circle cx="18" cy="15.5" r="2.5"/><path d="M9.5 17.5V6l11-2v11.5"/>',
  monde:        '<circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3c2.6 2.7 2.6 15.3 0 18-2.6-2.7-2.6-15.3 0-18z"/>',
  art:          '<path d="M12 3a9 9 0 100 18c1.4 0 2.2-1 2.2-2 0-1.5-1.4-1.7-1.4-2.9 0-.8.7-1.5 1.6-1.5H16a5 5 0 005-5c0-3.6-4-6.6-9-6.6z"/><circle cx="8" cy="11" r="1"/><circle cx="12" cy="8" r="1"/><circle cx="16" cy="10.5" r="1"/>',
  documentaire: '<rect x="3.5" y="6" width="12" height="12" rx="2"/><path d="M15.5 11l5-3v8l-5-3z"/>',
  patrimoine:   '<path d="M4 10.5L12 5l8 5.5"/><path d="M6 10.5V19M10 10.5V19M14 10.5V19M18 10.5V19M4 19h16"/>',
  rencontre:    '<circle cx="9" cy="9" r="3"/><path d="M3.5 19c0-3 2.5-5 5.5-5s5.5 2 5.5 5"/><path d="M16 7.5a3 3 0 010 5.4"/><path d="M17.5 19c0-1.9-.6-3.4-1.6-4.4"/>',
  frisson:      '<path d="M12 3.5c-4 0-7 3-7 6.8 0 2.4 1.1 3.9 2.4 5 .8.7 1.1 1.2 1.2 2.2l.2 2h6.4l.2-2c.1-1 .4-1.5 1.2-2.2 1.3-1.1 2.4-2.6 2.4-5 0-3.8-3-6.8-7-6.8z"/><circle cx="9.4" cy="10.4" r="1.1"/><circle cx="14.6" cy="10.4" r="1.1"/>',
};
const evIcon = n => EV_ICONS[n]
  ? `<svg class="ev-ico" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${EV_ICONS[n]}</svg>`
  : '';

// ═══════════════════════════════════════════════════════════
// ÉVÈNEMENTS — chargement (Supabase primaire, programme.json en repli : I3)
// ═══════════════════════════════════════════════════════════
function evFromSupabaseRows(rows) {
  return rows.map(r => ({
    cle: r.cle, type: r.type, forme: r.forme, titre: r.titre,
    description: r.description, date_debut: r.date_debut, date_fin: r.date_fin,
    precision: r.precision, affiche_url: r.affiche_url,
    films: (r.evenement_films || [])
      .sort((a,b) => (a.ordre||0) - (b.ordre||0))
      .map(f => ({ titre: f.films?.titre || f.titre, affiche: f.films?.poster || f.affiche_url || null, dates: [],
        fiche: f.films ? { ...f.films, titreOriginal: f.films.titre_original,
                           imdbRating: f.films.imdb_rating } : null })),
    creneaux: (r.evenement_seances || []).map(c => ({
      cinema: c.cinemas?.name || null, date: c.date, heure: toHeure(c.heure),
      titre_film: c.titre_film, invite: c.invite, description: c.description,
    })),
  }));
}

async function loadEventsFromSupabase() {
  if (!SUPABASE_URL || !SUPABASE_ANON_KEY || typeof supabase === 'undefined') return null;
  const { createClient } = supabase;
  const sb = createClient(SUPABASE_URL, SUPABASE_ANON_KEY);
  const { data, error } = await sb
    .from('evenements')
    .select(`
      cle, type, forme, titre, description, date_debut, date_fin, precision, affiche_url,
      evenement_films ( titre, ordre, affiche_url,
        films (titre, titre_original, annee, realisateur, duree, genres, synopsis,
               poster, backdrop, trailer, imdb_rating, cast) ),
      evenement_seances ( date, heure, titre_film, invite, description, cinemas (name) )
    `)
    .order('date_debut');
  if (error || !data) return null;
  return evFromSupabaseRows(data);
}

async function loadEventsMonths() {
  if (!SUPABASE_URL || !SUPABASE_ANON_KEY || typeof supabase === 'undefined') return;
  try {
    const { createClient } = supabase;
    const sb = createClient(SUPABASE_URL, SUPABASE_ANON_KEY);
    const { data } = await sb.from('evenement_mois').select('mois,selection_seed,resume_segments');
    for (const m of data || []) {
      if (m.selection_seed) evSeeds[m.mois] = m.selection_seed;
      if (m.resume_segments) evResumes[m.mois] = m.resume_segments;
    }
  } catch (e) { /* pas de mois en base : seed dérivée du mois, pas de résumé */ }
}

async function loadEvents() {
  try {
    const evs = await loadEventsFromSupabase();
    if (evs?.length) {
      await loadEventsMonths();
      console.info(`[CinémasLyon] Évènements Supabase — ${evs.length}`);
      return evs;
    }
  } catch (e) {
    console.warn('[CinémasLyon] Évènements Supabase indisponibles:', e?.message || e);
  }
  try {
    const res = await fetch('./programme.json');
    if (res.ok) {
      const data = await res.json();
      const evs = data.evenements || [];
      console.info(`[CinémasLyon] Évènements programme.json — ${evs.length}`);
      return evs;
    }
  } catch (e) {
    console.warn('[CinémasLyon] programme.json indisponible pour les évènements');
  }
  return [];
}

// ═══════════════════════════════════════════════════════════
// ÉVÈNEMENTS — fonctions pures (dates, tri, tirage)
// ═══════════════════════════════════════════════════════════
// @test-block:start — bloc extrait tel quel par tests/chip_dates.test.mjs
const evMoisDe   = iso => (iso || '').slice(0, 7);
const evMoisLabel = m => m ? `${MOIS_NOMS[Number(m.slice(5,7)) - 1]} ${m.slice(0,4)}` : '—';
// MOIS_NOMS est en minuscules parce qu'il s'écrit au fil du texte (« du 3 au 8
// juillet ») ; en tête d'une entrée de liste, le mois prend la majuscule.
const evMoisLabelCap = m => { const s = evMoisLabel(m); return s.charAt(0).toUpperCase() + s.slice(1); };
const _evJour = (iso, avecMois) => {
  const j = Number(iso.slice(8,10)), m = Number(iso.slice(5,7));
  return avecMois ? `${j} ${MOIS_NOMS[m-1]}` : String(j);
};

// @test-export:eventDateChip
// Chip de date — fonction PURE de (dates, mode, mois affiché).
// Règle du mois omis : on n'écrit le nom du mois que si la date déborde du mois
// affiché. Au niveau 2 il n'y a pas de mois affiché → `alwaysMonth` l'impose.
function eventDateChip(dates, moisAffiche, opts) {
  opts = opts || {};
  const avecMoisForce = !!opts.alwaysMonth;
  const uniq = [...new Set(dates || [])].sort();
  if (!uniq.length) {
    if (opts.precision === 'saison') return 'Cet été';
    return 'En cours';
  }
  const dansLeMois = iso => !avecMoisForce && evMoisDe(iso) === moisAffiche;
  const et = opts.et ? ' et ' : ' & ';   // « 15 et 24 juillet » au niveau 2
  const a = uniq[0], b = uniq[uniq.length - 1];
  // Liste de dates discrètes (1 ou 2) ; au-delà, on bascule sur la période —
  // le détail perdu est précisément ce que la fiche film révèlera.
  if (opts.mode !== 'periode' && uniq.length <= 2) {
    if (uniq.length === 1) return _evJour(a, !dansLeMois(a));
    if (dansLeMois(a) && dansLeMois(b)) return `${_evJour(a)}${et}${_evJour(b)}`;
    if (evMoisDe(a) === evMoisDe(b)) return `${_evJour(a)}${et}${_evJour(b, true)}`;
    return `${_evJour(a, true)}${et}${_evJour(b, true)}`;
  }
  if (a === b) return _evJour(a, !dansLeMois(a));
  if (dansLeMois(a) && dansLeMois(b)) return `${_evJour(a)} → ${_evJour(b)}`;
  if (evMoisDe(a) === evMoisDe(b)) return `${_evJour(a)} → ${_evJour(b, true)}`;
  return `${_evJour(a, true)} → ${_evJour(b, true)}`;
}

// Dates d'un évènement DANS LE PÉRIMÈTRE COURANT : sous filtre cinéma, la chip
// est dérivée des créneaux filtrés (filtré sur Comoedia, L'Inconnue affiche
// « 20 », pas « 20 & 24 ») — elle n'est jamais stockée.
// @test-export:evChipDates
function evChipDates(ev, cinema) {
  // « En cours » ne cadre rien pour le lecteur : un évènement doit toujours
  // porter des dates, une période ou un mois. Même sans fin annoncée par la
  // source, on affiche donc la période RÉELLEMENT connue (les séances déjà
  // programmées) plutôt qu'une mention floue. Seule `saison` garde son libellé,
  // qui est déjà un cadrage (« Cet été »).
  if (ev.precision === 'saison') return { dates: [], mode: 'liste' };
  const creneaux = (ev.creneaux || [])
    .filter(c => c.date && (!cinema || cinema === 'tous' || c.cinema === cinema))
    .map(c => c.date);
  // Sous filtre, l'enveloppe de l'évènement est écartée : elle couvre toutes
  // les salles. Sauf quand le filtre ne retranche rien (l'évènement n'est joué
  // que dans cette salle) — sinon un évènement dont la source n'a pas daté le
  // créneau afficherait « En cours » alors qu'on connaît sa période.
  const salles = new Set((ev.creneaux || []).map(c => c.cinema).filter(Boolean));
  const filtre = cinema && cinema !== 'tous'
              && !(salles.size === 1 && salles.has(cinema));
  const enveloppe = filtre ? [] : [ev.date_debut, ev.date_fin].filter(Boolean);
  const dates = new Set(creneaux);
  const toutes = [...new Set([...creneaux, ...enveloppe])].sort();
  if (!toutes.length) return { dates: [], mode: 'liste' };
  // Forme « liste » (« 20 & 24 ») seulement si les créneaux datés SUFFISENT à
  // décrire l'évènement : deux au plus, et couvrant les bornes annoncées.
  // Sinon c'est une période — un festival dont on ne connaît qu'une séance ne
  // s'écrit pas « 1 juillet & 1 septembre ».
  const discret = dates.size > 0 && dates.size <= 2 && enveloppe.every(d => dates.has(d));
  return discret ? { dates: [...dates].sort(), mode: 'liste' }
                 : { dates: [toutes[0], toutes[toutes.length - 1]], mode: 'periode' };
}

function evEnScope(ev, cinema, type) {
  if (type && type !== 'tous' && ev.type !== type) return false;
  if (!cinema || cinema === 'tous') return true;
  return (ev.creneaux || []).some(c => c.cinema === cinema);
}

function evDansLeMois(ev, mois) {
  const d = evMoisDe(ev.date_debut) || evMoisDe(ev.date_fin);
  const f = evMoisDe(ev.date_fin) || evMoisDe(ev.date_debut);
  return d <= mois && mois <= f;
}

// Passé = la dernière date connue dans le périmètre est antérieure à
// aujourd'hui. Mêmes dates que la chip : ce que la ligne annonce décide. Sans
// aucune date (« Cet été »), seule une fin explicite peut trancher.
// @test-export:evPasse
function evPasse(ev, cinema, aujourdhui) {
  const { dates } = evChipDates(ev, cinema);
  const fin = dates.length ? [...dates].sort().pop() : ev.date_fin;
  return !!fin && fin < aujourdhui;
}

// L'évènement qui N'EST qu'un film : un seul film, sous son propre titre. Un
// cycle dont on ne connaît encore qu'un film garde son détail.
// @test-export:evFilmSeul
function evFilmSeul(ev) {
  const films = ev.films || [];
  return films.length === 1 && normalizeTitle(films[0].titre) === normalizeTitle(ev.titre)
    ? films[0] : null;
}

// Les évènements qui concernent un film, avec ses seuls créneaux à venir dans le
// périmètre (`aujourdhui` vide : tous, passés compris). Un créneau sans
// `titre_film` ne vaut que si l'évènement n'a qu'un film.
// @test-export:evEncarts
function evEncarts(events, titre, cinema, aujourdhui) {
  const k = normalizeTitle(titre);
  const quand = c => `${c.date} ${c.heure || ''}`;
  return (events || []).map(ev => {
    const films = ev.films || [];
    const mono = films.length === 1 && normalizeTitle(films[0].titre) === k;
    const creneaux = (ev.creneaux || []).filter(c => c.date
      && (c.titre_film ? normalizeTitle(c.titre_film) === k : mono)
      && (!cinema || cinema === 'tous' || c.cinema === cinema)
      && (!aujourdhui || c.date >= aujourdhui))
      .sort((a, b) => quand(a).localeCompare(quand(b)));
    return { ev, creneaux };
  }).filter(e => e.creneaux.length)
    .sort((a, b) => quand(a.creneaux[0]).localeCompare(quand(b.creneaux[0])));
}

// La description d'un évènement à un film est souvent le synopsis recopié par la
// salle : on ne la montre que si elle parle de la séance elle-même.
// @test-export:evTexteSeance
function evTexteSeance(ev) {
  const t = (ev.description || '').trim();
  if ((ev.films || []).length !== 1) return t;
  return /séance|en présence|présentée?(?![a-zà-ÿ])|rencontre|débat|projection|festival|club|cycle|hommage|animée?(?![a-zà-ÿ])|suivie? d|à l.occasion|découvrez|avant-première|ciné-/i.test(t) ? t : '';
}

// Liste noire : des mentions qui ne disent rien de plus que le bandeau. Les
// termes vivent dans data/mentions-vides.txt. Seule la mention ENTIÈRE est
// écartée (casse, espaces et point final ignorés).
const evMentionNue = t => normalizeTitle(t).replace(/[\s.!]+$/, '');
let evMentionsVides = new Set();
// @test-export:evLireMentions
function evLireMentions(contenu) {
  evMentionsVides = new Set((contenu || '').split('\n')
    .filter(l => l.trim() && !l.trim().startsWith('#'))
    .map(evMentionNue));
}
// @test-export:evMentionUtile
function evMentionUtile(texte) {
  const t = (texte || '').trim();
  return evMentionsVides.has(evMentionNue(t)) ? '' : t;
}

// Mois qui portent au moins un évènement du périmètre : c'est cette liste qui
// alimente LES TROIS chemins de navigation (flèches, sélecteur, « Mois
// suivant ») — un mois vide n'est atteignable par aucun.
// @test-export:monthsWithEvents
function monthsWithEvents(events, cinema, type, aujourdhui) {
  const courant = evMoisDe(aujourdhui || new Date().toISOString().slice(0,10));
  const mois = new Set();
  for (const ev of events) {
    if (!evEnScope(ev, cinema, type)) continue;
    let m = evMoisDe(ev.date_debut) || evMoisDe(ev.date_fin);
    const fin = evMoisDe(ev.date_fin) || m;
    let garde = 0;
    while (m && m <= fin && garde++ < 24) {
      if (m >= courant) mois.add(m);
      const y = Number(m.slice(0,4)), mm = Number(m.slice(5,7));
      m = mm === 12 ? `${y+1}-01` : `${y}-${String(mm+1).padStart(2,'0')}`;
    }
  }
  return [...mois].sort();
}

// Tri de la liste (§7.3) : d'abord le bloc large (ce qui couvre tout le mois ou
// reste imprécis), du plus long au plus court ; puis le bloc daté.
// @test-export:sortEvents
function sortEvents(events, mois) {
  // Bloc large = ce qui ENJAMBE le mois affiché (commence avant, finit après).
  // La précision n'entre plus dans le critère : depuis que la jointure date
  // tout, `en_cours` couvre aussi des ressorties de quelques jours, qui
  // remontaient en tête de liste devant des évènements bien plus larges.
  const large = ev => {
    const d = ev.date_debut, f = ev.date_fin;
    if (!d && !f) return true;
    if (!d || !f) return false;
    return evMoisDe(d) < mois && evMoisDe(f) > mois;
  };
  const duree = ev => {
    // Durée inconnue ⇒ 0 : un évènement dont on ignore l'étendue ne doit pas
    // coiffer un festival de deux mois en tête de liste.
    if (!ev.date_debut || !ev.date_fin) return 0;
    return (new Date(ev.date_fin) - new Date(ev.date_debut)) / 86400000;
  };
  return [...events].sort((a, b) => {
    const la = large(a), lb = large(b);
    if (la !== lb) return la ? -1 : 1;
    if (la) return duree(b) - duree(a) || a.titre.localeCompare(b.titre);
    // Bloc daté : date_debut croissante, repli sur date_fin quand elle manque.
    const da = a.date_debut || a.date_fin || '', db = b.date_debut || b.date_fin || '';
    return da.localeCompare(db) || a.titre.localeCompare(b.titre);
  });
}

// Tirage stable une semaine, identique pour tous les visiteurs : hash FNV-1a de
// (graine, mois, filtres, clé). La graine est reposée à chaque run du scraper.
function _evHash(str) {
  let h = 2166136261 >>> 0;
  for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 16777619) >>> 0; }
  return h >>> 0;
}

// Nombre de cartes selon le nombre d'ÉLIGIBLES DU PÉRIMÈTRE AFFICHÉ (§6.1) —
// et non l'intersection d'un tirage global, qui donnerait 0, 1 ou 2 cartes au
// hasard sous filtre.
// @test-export:pickSelection
function pickSelection(events, seed, scope) {
  const eligibles = events.filter(ev => evAffiche(ev));
  const n = eligibles.length;
  const cible = n === 0 ? 0 : n <= 3 ? 1 : n <= 6 ? 3 : 5;
  return eligibles
    .map(ev => ({ ev, r: _evHash(`${seed}|${scope}|${ev.cle}`) }))
    .sort((a, b) => a.r - b.r || a.ev.cle.localeCompare(b.ev.cle))
    .slice(0, Math.min(cible, n))
    .map(x => x.ev)
    .sort((a, b) => (a.date_debut || '').localeCompare(b.date_debut || ''));
}
// ── Déduplication des évènements ──────────────────────────────────────────
// Supabase peut porter PLUSIEURS lignes pour un même évènement. Deux causes,
// toutes deux dans la clé d'idempotence du scraper (`event_dedup_key`) :
//   • elle s'ancre sur le MOIS DE DÉBUT — or celui-ci glisse dès qu'un
//     évènement long traverse un changement de mois (la source rogne le début
//     à aujourd'hui). Une 2e ligne naît, la 1re reste. C'est mécanique et ça
//     se répète chaque mois ;
//   • l'identité vaut le titre du FILM quand il y en a exactement un, sinon
//     celui de l'évènement — deux lignes du même évènement divergent donc si
//     l'une porte un film et l'autre non.
// Corriger le scraper n'effacerait pas les lignes déjà écrites : on fusionne
// donc à la LECTURE. Fusionner plutôt qu'écarter — chaque ligne peut détenir
// des films ou des créneaux que l'autre n'a pas.
function _evPeriodesSeChevauchent(a, b) {
  const d1 = a.date_debut || a.date_fin, f1 = a.date_fin || a.date_debut;
  const d2 = b.date_debut || b.date_fin, f2 = b.date_fin || b.date_debut;
  if (!d1 || !d2) return true;      // sans date, rien ne permet de les séparer
  return d1 <= f2 && d2 <= f1;
}

function _evFusionner(cible, autre) {
  // Période élargie : les deux lignes décrivent le même évènement vu de deux
  // runs, celle qui commence le plus tôt et finit le plus tard fait foi.
  const debuts = [cible.date_debut, autre.date_debut].filter(Boolean).sort();
  const fins   = [cible.date_fin,   autre.date_fin].filter(Boolean).sort();
  if (debuts.length) cible.date_debut = debuts[0];
  if (fins.length)   cible.date_fin   = fins[fins.length - 1];

  for (const k of ['description', 'affiche_url', 'forme', 'precision', 'source', 'source_url']) {
    if (!cible[k] && autre[k]) cible[k] = autre[k];
  }

  const vusF = new Set((cible.films || []).map(f => normalizeTitle(f.titre || '')));
  for (const f of autre.films || []) {
    const k = normalizeTitle(f.titre || '');
    if (k && !vusF.has(k)) { vusF.add(k); (cible.films = cible.films || []).push(f); }
  }

  const sig = c => `${c.cinema}|${c.date}|${(c.heure || '').slice(0, 5)}|${normalizeTitle(c.titre_film || '')}`;
  const vusC = new Set((cible.creneaux || []).map(sig));
  for (const c of autre.creneaux || []) {
    if (!vusC.has(sig(c))) { vusC.add(sig(c)); (cible.creneaux = cible.creneaux || []).push(c); }
  }
}

function dedupeEvents(events) {
  const groupes = new Map();
  for (const ev of events || []) {
    // Même type ET même titre : deux évènements distincts ne partagent pas les
    // deux. Le chevauchement de période tranche ensuite les éditions annuelles
    // d'un même rendez-vous, qui doivent rester séparées.
    const cle = `${ev.type}|${normalizeTitle(ev.titre || '')}`;
    const lot = groupes.get(cle);
    if (!lot) { groupes.set(cle, [ev]); continue; }
    const jumeau = lot.find(x => _evPeriodesSeChevauchent(x, ev));
    if (jumeau) _evFusionner(jumeau, ev);
    else lot.push(ev);
  }
  return [...groupes.values()].flat();
}

// @test-block:end

// Affiche d'un évènement (§6.2) : poster TMDB du film quand l'évènement EST un
// film, sinon l'affiche maison rapatriée, sinon l'affiche d'un film lié.
function evAffiche(ev) {
  // Choix déjà arbitré par evSubstituerAffiche() : on s'y tient. Sans cette
  // mémoire, le moindre re-rendu de l'éventail (changement de filtre, retour
  // d'onglet) réécrirait le src et perdrait la variante texturable.
  if (ev._afficheOk) return ev._afficheOk;
  const films = ev.films || [];
  if (films.length === 1) {
    const connu = allFilms.find(f => normalizeTitle(f.titre) === normalizeTitle(films[0].titre));
    if (connu?._poster) return connu._poster;
    if (films[0].affiche) return films[0].affiche;
  }
  if (ev.affiche_url) return ev.affiche_url;
  for (const f of films) {
    if (f.affiche) return f.affiche;
    const connu = allFilms.find(x => normalizeTitle(x.titre) === normalizeTitle(f.titre));
    if (connu?._poster) return connu._poster;
  }
  return null;
}

// Toutes les affiches possibles pour un évènement, du plus au moins souhaitable.
// Le PREMIER élément est exactement ce que renvoie evAffiche() : l'ordre de
// préférence éditorial ne change pas, on se contente de savoir quoi essayer
// ensuite si la première n'est pas exploitable.
function evAffichesCandidates(ev) {
  const films = ev.films || [];
  const out = [];
  const pousse = u => { if (u && !out.includes(u)) out.push(u); };
  if (films.length === 1) {
    const connu = allFilms.find(f => normalizeTitle(f.titre) === normalizeTitle(films[0].titre));
    pousse(connu?._poster);
    pousse(films[0].affiche);
  }
  pousse(ev.affiche_url);
  for (const f of films) {
    pousse(f.affiche);
    const connu = allFilms.find(x => normalizeTitle(x.titre) === normalizeTitle(f.titre));
    pousse(connu?._poster);
  }
  return out;
}

// Une même affiche existe souvent sous DEUX URLs : celle du CDN de la salle, et
// la copie rapatriée dans Supabase. La première est privilégiée à l'affichage,
// mais elle n'a pas toujours d'en-tête CORS — auquel cas le pli ne peut pas
// jouer, alors qu'une variante utilisable est là.
// On substitue donc la source de l'<img> AVANT de dévoiler l'éventail : le
// visuel reste celui de l'évènement, seule l'origine change, et le tissu
// texture exactement ce que l'utilisateur verra à l'arrivée.
// Rien à faire côté données : c'est un filet, pas un remplacement du
// rapatriement côté scraper (qui reste la solution de fond).
async function evSubstituerAffiche(carte) {
  const ev = evSel[+carte.dataset.i];
  const img = carte.querySelector('img');
  if (!ev || !img) return;
  const actuelle = img.currentSrc || img.src;
  if (!actuelle) return;
  if (await evSondeTexture(actuelle)) { ev._afficheOk = actuelle; return; }
  for (const alt of evAffichesCandidates(ev)) {
    if (alt === actuelle) continue;
    if (await evSondeTexture(alt)) { ev._afficheOk = alt; img.src = alt; return; }
  }
  // Aucune variante exploitable : la carte arrivera en fondu, comme prévu.
}

const evSousClasse = ev => ev.forme ? EV_FORME_LABEL[ev.forme] : EV_TYPE_LABEL[ev.type];

// ═══════════════════════════════════════════════════════════
// ÉVÈNEMENTS — rendu
// ═══════════════════════════════════════════════════════════
function evScopeEvents(mois = evMois) {
  return evData.filter(ev => evEnScope(ev, filtreCinema, filtreType) && evDansLeMois(ev, mois));
}

// Date LOCALE : `toISOString` est en UTC et daterait encore d'hier entre
// minuit et 1 h (ou 2 h) à Lyon.
function evAujourdhui() {
  const d = new Date();
  return `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,'0')}-${String(d.getDate()).padStart(2,'0')}`;
}
const evAVenir = events => events.filter(ev => !evPasse(ev, filtreCinema, evAujourdhui()));
// Les évènements passés sont masqués tant que le bouton ne les rappelle pas.
let evVoirPasses = false;

function evTogglePasses() {
  evVoirPasses = !evVoirPasses;
  // La liste seule change : la sélection ne tire que dans l'à-venir, la
  // re-rendre rejouerait l'éventail pour rien.
  const events = evScopeEvents();
  renderEvList(events);
}

// ── Préchargement des mois voisins ────────────────────────────────────────
// Changer de mois doit être instantané. On résout les affiches des mois
// adjacents dès que le mois courant est posé : la sonde est la MÊME que celle
// de la substitution, donc la passe fait deux choses d'un coup — elle met les
// images en cache navigateur, et elle tranche déjà quelle variante est
// texturable (`_afficheOk`). En arrivant sur le mois, il ne reste rien à
// décider ni à télécharger.
// Mémorisé par (mois + périmètre) : la sélection dépend des filtres, changer de
// salle ou de type redonne d'autres évènements.
const _evMoisPrecharges = new Set();

async function evPrechargerMois(mois) {
  if (!mois) return;
  const cle = `${mois}|${filtreCinema}|${filtreType}`;
  if (_evMoisPrecharges.has(cle)) return;
  _evMoisPrecharges.add(cle);

  const sel = pickSelection(evAVenir(evScopeEvents(mois)), evSeeds[mois] || mois,
                            `${filtreCinema}|${filtreType}|${mois}`);
  for (const ev of sel) {
    if (ev._afficheOk) continue;               // déjà tranché
    for (const cand of evAffichesCandidates(ev)) {
      if (await evSondeTexture(cand)) { ev._afficheOk = cand; break; }
    }
  }
}

function evPrechargerMoisVoisins() {
  const dispos = evMoisDispos();
  const i = dispos.indexOf(evMois);
  if (i < 0) return;
  const voisins = [dispos[i - 1], dispos[i + 1]].filter(Boolean);
  if (!voisins.length) return;
  // En temps mort : le mois AFFICHÉ passe avant ses voisins, ses propres
  // affiches et son pli ne doivent pas attendre derrière un préchargement.
  const lancer = () => voisins.forEach(evPrechargerMois);
  if (window.requestIdleCallback) requestIdleCallback(lancer, { timeout: 3000 });
  else setTimeout(lancer, 600);
}

function renderEvents() {
  if (!evMois) evMois = monthsWithEvents(evData, filtreCinema, filtreType)[0]
                     || new Date().toISOString().slice(0, 7);
  buildEvTypeSeg();
  updateMonthButton();

  const events = evScopeEvents();
  const filtreActif = filtreCinema !== 'tous' || filtreType !== 'tous';

  // Résumé : masqué dès qu'un filtre est actif — il décrit le mois entier, il
  // serait faux. Absent aussi quand le scraper n'a rien pu générer.
  const resume = !filtreActif ? evResumes[evMois] : null;
  const elResume = document.getElementById('evSummary');
  elResume.classList.toggle('hidden', !resume);
  if (resume) elResume.innerHTML = evResumeHtml(resume);

  renderEvSelection(evAVenir(events));
  renderEvList(events);

  const suivant = evMoisSuivant();
  const btn = document.getElementById('evNextMonth');
  btn.classList.toggle('hidden', !suivant);
  if (suivant) btn.textContent = 'Mois suivant';
  document.getElementById('evListHead').classList.toggle('hidden', !events.length);
}

// Rend les segments typés du résumé. Une icône est SOUDÉE au premier mot qui la
// suit : seule en bout de ligne, séparée de ce qu'elle annonce, elle ne veut
// plus rien dire. Le reste du segment se coupe normalement.
function evResumeHtml(segments) {
  const classe = seg => `ev-seg-${seg.s === 'strong' ? 'strong' : 'mute'}`;
  let html = '';
  for (let i = 0; i < segments.length; i++) {
    const seg = segments[i];
    if (!seg.icon) { html += `<span class="${classe(seg)}">${escHtml(seg.t || '')}</span>`; continue; }
    const suite = segments[i + 1];
    if (!suite || !suite.t) { html += evIcon(seg.icon); continue; }
    const m = /^(\s*\S+)([\s\S]*)$/.exec(suite.t);
    if (!m) { html += evIcon(seg.icon); continue; }
    html += `<span class="ev-seg-lie">${evIcon(seg.icon)}<span class="${classe(suite)}">${escHtml(m[1])}</span></span>`;
    if (m[2]) html += `<span class="${classe(suite)}">${escHtml(m[2])}</span>`;
    i++;   // le segment de texte a été consommé avec l'icône
  }
  return html;
}

// ── Bac à sable : éventail forcé à 5 cartes ───────────────────────────────
// `index.html?tissu-demo` complète la sélection avec des affiches de test, pour
// éprouver la configuration à 5 cartes — elle ne se présente pas tous les mois,
// et sans elle on ne voit jamais les deux rangs latéraux à l'œuvre.
// Les affiches choisies sont servies avec un en-tête CORS : sans ça elles
// retomberaient sur le fondu et le test ne montrerait rien.
// Sans le paramètre, la fonction rend la sélection telle quelle — aucun effet
// en production, rien n'est écrit ni envoyé.
const TISSU_DEMO_AFFICHES = [
  'https://all.web.img.acsta.net/pictures/23/06/27/16/09/1673570.jpg',
  'https://all.web.img.acsta.net/pictures/19/06/28/12/11/5522147.jpg',
];

function evTissuDemo(sel) {
  if (!sel.length) return sel;
  try {
    if (!new URLSearchParams(location.search).has('tissu-demo')) return sel;
  } catch (_) { return sel; }
  const out = [...sel];
  for (let i = 0; out.length < 5; i++) {
    // CLONE d'un évènement réel, dont on ne change que la clé, le titre et
    // l'affiche : dates, chips et période restent valides, donc aucune des
    // fonctions d'affichage n'a de cas particulier à connaître.
    // `films: []` force evAffiche à retomber sur `affiche_url` — sinon
    // l'affiche du film cloné reprendrait le dessus.
    out.push({ ...sel[i % sel.length], films: [],
               cle: '__tissu-demo-' + i,
               titre: 'Affiche de test ' + (i + 1),
               affiche_url: TISSU_DEMO_AFFICHES[i % TISSU_DEMO_AFFICHES.length] });
  }
  return out;
}

function renderEvSelection(events) {
  const bloc = document.getElementById('evSelection');
  const seed = evSeeds[evMois] || evMois;
  evSel = evTissuDemo(pickSelection(events, seed, `${filtreCinema}|${filtreType}|${evMois}`));
  // Périmètre vide (une salle sans aucun évènement éligible) ⇒ pas de bloc
  // sélection, la liste suit directement. Ni carte fantôme, ni message d'erreur.
  bloc.classList.toggle('hidden', !evSel.length);
  if (!evSel.length) return;
  // Éventail centré à l'ouverture : la carte du milieu est le highlight, les
  // autres se déploient de part et d'autre (la navigation, elle, ne re-rend pas).
  evSelIdx = Math.floor((evSel.length - 1) / 2);
  // Nouvelle sélection : le centre redevient un choix automatique, donc
  // soumis à la règle « une affiche exploitable au centre ».
  _evNavManuelle = false;
  _evApparitionLancee = false;
  _evChoixPromesse = null;
  _evAffichesPretes = null;

  document.getElementById('evFan').innerHTML = evSel.map((ev, i) => {
    const src = evAffiche(ev);
    return `<button type="button" class="ev-card" data-i="${i}" onclick="evFanFocus(${i})" aria-label="${escAttr(ev.titre)}">
      ${src ? `<img src="${escAttr(src)}" alt="" loading="lazy" onload="evCardOrient(this)" onerror="evCardFallback(this)">`
            : `<img src="assets/visual-fallback.webp" alt="" loading="lazy" onload="evCardOrient(this)">`}
    </button>`;
  }).join('');

  // Dégradation à une seule carte : ni cartes latérales, ni flèches, ni swipe.
  bloc.classList.toggle('is-solo', evSel.length === 1);
  evFanApply();
  // L'apparition est une ARRIVÉE (la sélection se montre), pas une navigation —
  // d'où l'armement ici et non dans evFanApply. Elle ne se JOUE toutefois que
  // lorsque l'éventail atteint le centre de l'écran.
  evPreparerApparition();
  // Le mois courant est posé : on prend de l'avance sur ses voisins.
  evPrechargerMoisVoisins();
}

function evCardOrient(img) {
  const carte = img.closest('.ev-card');
  if (!carte) return;
  // Le morphing ne s'arme qu'APRÈS le premier calibrage : sinon la carte
  // animerait sa mise au bon gabarit à l'arrivée de l'image, ce qui se verrait
  // comme un sursaut au chargement.
  carte.classList.add('is-pret');
  evCentrerAfficheExploitable();
}

// ── Une affiche exploitable au centre ─────────────────────────────────────
// C'est la carte CENTRALE qui porte le dépliage : y placer une affiche que le
// shader ne peut pas texturer revient à désactiver l'effet. Une image
// cross-origin sans en-tête CORS est dans ce cas — `cinemas-lumiere.com`
// n'en sert pas.
// Le test n'est possible qu'une fois l'image chargée, donc pas au moment où
// renderEvSelection choisit le centre : d'où cette correction à la volée. Elle
// est invisible, l'éventail étant encore escamoté en attendant le premier scroll.
let _evNavManuelle = false;

const _evOrientationConnue = carte => {
  const im = carte.querySelector('img');
  return !!(im && im.naturalWidth);
};

// Sonde CORS : une affiche cross-origin sans en-tête `Access-Control-Allow-Origin`
// ne peut pas devenir une texture. On le vérifie en la rechargeant avec
// `crossOrigin` — exactement la requête que fera le module, donc sonder le
// centre ne coûte rien de plus. Mémorisé par URL.
const _evSondes = new Map();
function evSondeTexture(src) {
  if (!src) return Promise.resolve(false);
  if (!_evSondes.has(src)) {
    _evSondes.set(src, new Promise(res => {
      const im = new Image();
      im.crossOrigin = 'anonymous';
      im.onload  = () => res(true);
      im.onerror = () => res(false);
      setTimeout(() => res(false), 5000);
      im.src = src;
    }));
  }
  return _evSondes.get(src);
}

const _evSrcDe = carte => {
  const im = carte.querySelector('img');
  return im && (im.currentSrc || im.src);
};

// Le centrage sonde le réseau, il est donc ASYNCHRONE — et il se termine par un
// evFanApply, qui remet l'éventail à plat et détruit le tissu. Laisser une
// décision aboutir après le lancement de l'apparition tuait l'animation une fois
// sur deux, selon l'instant du scroll. D'où deux verrous : l'apparition attend
// la décision en cours, et une fois lancée le centre est figé.
let _evChoixEnCours = false, _evChoixPromesse = null, _evApparitionLancee = false;

// Enveloppe SYNCHRONE : elle pose le verrou et publie la promesse avant le
// moindre `await`, sinon deux chargements d'image rapprochés lanceraient deux
// décisions concurrentes.
function evCentrerAfficheExploitable() {
  // ⚠️ UNIQUEMENT tant que l'éventail est escamoté, c'est-à-dire quand
  // l'apparition est encore à jouer. Le décalage appelle evFanApply, qui fait
  // TOURNER l'éventail : hors de cet instant, ça se voit exactement comme une
  // flèche pressée toute seule — c'est ce qui se produisait à chaque changement
  // de mois. Et sans pli à jouer, recentrer ne sert à rien.
  const fan = document.getElementById('evFan');
  if (!fan || !fan.classList.contains('ev-attente')) return;
  // Dès que l'utilisateur a navigué, son choix prime — même sur une affiche que
  // le pli ne saura pas texturer. Et une fois l'apparition lancée, le centre
  // ne bouge plus (le décalage détruirait le tissu naissant).
  if (_evApparitionLancee || _evNavManuelle || _evChoixEnCours) return;
  _evChoixEnCours = true;
  _evChoixPromesse = _evChoisirCentre().finally(() => { _evChoixEnCours = false; });
}

async function _evChoisirCentre() {
  const n = evSel.length;
  if (n < 2) return;
  const cartes = [...document.querySelectorAll('#evFan .ev-card')];
  const parIndex = i => cartes.find(c => +c.dataset.i === i);

  const centre = parIndex(evSelIdx);
  if (!centre || !_evOrientationConnue(centre)) return;
  if (await evSondeTexture(_evSrcDe(centre))) return;   // le centre convient

  // Décalage le plus court, en alternant droite puis gauche pour ne pas
  // systématiquement pencher du même côté.
  const candidats = [];
  for (let d = 1; d <= Math.floor(n / 2); d++)
    for (const s of [1, -1]) candidats.push(((evSelIdx + d * s) % n + n) % n);

  for (const i of candidats) {
    const c = parIndex(i);
    if (!c || !_evOrientationConnue(c)) continue;
    if (await evSondeTexture(_evSrcDe(c))) {
      if (i !== evSelIdx && !_evNavManuelle) { evSelIdx = i; evFanApply(); }
      return;
    }
  }
  // Aucune affiche exploitable (ou aucune encore chargée) : on garde le centre
  // courant. Un chargement ultérieur relancera la recherche.
}

// Les affiches de source vivent sur des CDN qui refusent le hotlink (403) et
// dont les URLs tournent — d'où le rapatriement côté scraper. Si l'image casse
// malgré tout, on garde la carte (le NOMBRE de cartes suit une règle, il ne doit
// pas dépendre d'un 403) et on retombe sur le visuel local.
function evCardFallback(img) {
  img.onerror = null;
  img.src = 'assets/visual-fallback.webp';
  img.closest('.ev-card')?.classList.add('is-pret');
}

// ═══════════════════════════════════════════════════════════
// APPARITION « TISSU » — affiche centrale de l'éventail
// ═══════════════════════════════════════════════════════════
// L'affiche du centre se déplie comme une étoffe qui se dépose (shader WebGL2),
// les latérales gardent leur apparition CSS. Le module vit dans `src/cloth.js`
// et se charge en import DYNAMIQUE — le même fichier que le labo de réglage
// (design/lab/cloth.html), donc un seul endroit où le pli existe. GitHub Pages
// publie tout le dépôt (`path: .`), le fichier est donc servi tel quel.
//
// L'effet est un BONUS, jamais une condition d'affichage : il s'efface sans
// bruit si WebGL2 manque, si l'import échoue, si l'utilisateur a demandé moins
// de mouvement, ou si l'affiche ne s'accompagne pas d'en-tête CORS — cas
// fréquent, les affiches de `cinemas-lumiere.com` n'en ont pas et une image
// cross-origin sans partage ne peut pas devenir une texture.

// Réglages issus du labo (design/lab/cloth.html → « Copier »). Les clés absentes
// gardent leur défaut module. ⚠️ `ratioCadre` n'a rien à faire ici : il se
// calcule par carte depuis le gabarit RENDU — l'échelle de l'éventail est
// élastique (--ev-u) et les rangs latéraux sont réduits, le figer casserait le
// cadrage dès le premier palier de largeur. `rayon` non plus : il est lu sur la
// carte, sinon les coins du pli et ceux du cadre divergent.
// UN SEUL réglage : l'accueil et la navigation entre mois partagent désormais
// la même animation, et ne diffèrent plus que par leur déclenchement (premier
// scroll et une seule fois pour l'accueil, immédiat et à chaque mois sinon).
const TISSU_PRESET = {
  duree: 2400, retard: 0, ampliRebond: 0,
  angle: -90, nbPlis: 1.5, amplitude: 0.3, arete: 0,
  desordre: 0.1, derive: 0.2, nbRides: 2.4, amplitudeRides: 0.26,
  retrait: 1, balayage: 1.2, traineBord: 0.55,
  chute: 0.05, approche: 0.06, profondeurZ: 0,
  perspective: 0.32, rotation: 5, debordement: 1.28,
  lumiereX: -0.45, lumiereY: 0.7, ombre: 0.3, eclat: 0.16, translucide: 0.22,
  iriIntensite: 0.42, iriFresnel: 2.6, iriEchelle: 1.35,
  iriDecalage: 0.1, iriVitesse: 0.25, iriRepos: 0.03,
  grain: 0.03, voile: 0.9, opacite: 1, subdivisions: 64, rayon: 0.094,
};
// Courbe d'accélération, en cubic-bezier (cf. éditeur du labo).
const TISSU_COURBE = [0.291, 0.2388, 0.2864, 0.9742];
// Cadence des cartes LATÉRALES : `retard` + `decalage` × rang. Sert au pli
// comme au fondu de repli, pour que les deux chemins aient le même tempo.
// `duree` et `montee` ne concernent que le fondu.
const TISSU_COTES = { duree: 700, retard: 120, decalage: 90, montee: 18 };
// Étagement en profondeur : chaque rang part d'un Z différent, les cartes du
// fond arrivent de plus loin. Négatif = en retrait.
const TISSU_ETAGEMENT_Z = -0.15;

function _tissuReglages() {
  return { preset: TISSU_PRESET, courbe: TISSU_COURBE,
           cotes: TISSU_COTES, zRang: TISSU_ETAGEMENT_Z };
}

let _tissuMod = null;
// Un renderer par carte : l'éventail en compte cinq au plus, sous le plafond de
// contextes WebGL des navigateurs (~8 à 16). Les cartes dont l'affiche n'est pas
// texturable n'en consomment aucun — elles retombent sur le fondu.
let _tissus = [];
// Génération : chaque appel invalide le précédent. Sans ce jeton, une
// continuation asynchrone partie sur un éventail déjà re-rendu viendrait
// accrocher son canvas à une carte qui n'existe plus.
let _tissuGen = 0;

function _tissuUtilisable() {
  if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) return false;
  try { return !!document.createElement('canvas').getContext('webgl2'); }
  catch (_) { return false; }
}

// ⚠️ L'ORDRE compte. `detruire()` appelle `loseContext()`, et un canvas au
// contexte perdu se peint VIDE : le détruire avant de le retirer laissait une
// image blanche à la place de l'affiche, le temps d'une frame. On rend donc
// l'affiche d'abord, on détache le canvas ensuite, et on ne libère le contexte
// qu'une fois l'élément hors du document — plus rien ne peut le peindre.
function _tissuLacher(t) {
  t.carte.classList.remove('tissu-en-cours');
  t.canvas.remove();
  t.cloth.detruire();
}

function _tissuNettoyer() {
  for (const t of _tissus) _tissuLacher(t);
  _tissus = [];
  // Toujours redonner l'affiche, quel que soit le chemin de sortie : une carte
  // laissée en `tissu-en-cours` resterait vide à l'écran.
  document.querySelectorAll('.ev-card.tissu-en-cours')
          .forEach(c => c.classList.remove('tissu-en-cours'));
}

// Attend qu'une image soit mesurable — c'est elle qui donne le gabarit.
function _tissuAttendreImage(img) {
  if (img.complete && img.naturalWidth) return Promise.resolve();
  return new Promise(res => {
    img.addEventListener('load', res, { once: true });
    img.addEventListener('error', res, { once: true });
    setTimeout(res, 1500);
  });
}

/**
 * Monte le pli sur toutes les cartes visibles de l'éventail et le joue.
 * Renvoie la liste des cartes effectivement prises en charge — l'appelant fait
 * arriver les autres en fondu.
 */
async function evTissuApparition() {
  const gen = ++_tissuGen;
  _tissuNettoyer();
  if (!_tissuUtilisable()) return [];

  const fan = document.getElementById('evFan');
  if (!fan) return [];
  const cartes = [...fan.querySelectorAll('.ev-card')]
    .filter(c => !c.classList.contains('hidden'));
  if (!cartes.length) return [];

  await Promise.all(cartes.map(c => _tissuAttendreImage(c.querySelector('img'))));
  if (gen !== _tissuGen) return [];

  try {
    _tissuMod = _tissuMod || await import('./src/cloth.js');
  } catch (e) {
    console.warn('[CinémasLyon] module tissu non chargé — affiches normales', e);
    return [];
  }
  if (gen !== _tissuGen) return [];

  const { preset, courbe, cotes, zRang } = _tissuReglages();
  const base = { ..._tissuMod.CLOTH_DEFAUTS, ...preset };
  const k = base.debordement;
  const prises = [];
  const montages = [];

  for (const carte of cartes) {
    const img = carte.querySelector('img');
    if (!img || !img.naturalWidth) continue;
    const cs = getComputedStyle(img);
    const l = parseFloat(cs.width), h = parseFloat(cs.height);
    if (!l || !h) continue;

    const niveau = +carte.dataset.niveau || 0;
    const rang = _evRangCarte(carte);

    const canvas = document.createElement('canvas');
    canvas.className = 'ev-tissu';
    canvas.setAttribute('aria-hidden', 'true');
    canvas.style.width  = Math.round(l * k) + 'px';
    canvas.style.height = Math.round(h * k) + 'px';
    carte.appendChild(canvas);

    // `ratioCadre` vient du gabarit RENDU de CETTE carte : les rangs latéraux
    // sont réduits (× .9 puis × .81) et l'échelle de l'éventail est élastique.
    // `profondeurZ` s'étage par niveau — les rangs du fond arrivent de plus loin.
    // Le rayon du pli est LU sur la carte plutôt que réglé à part : les deux
    // divergeaient (12px en CSS, l'équivalent de 16px dans le shader), et le
    // coin sautait à la fin du vol. `rayon` étant une fraction du petit côté,
    // il se recalcule pour chaque gabarit et suit l'échelle élastique.
    const rayonPx = parseFloat(getComputedStyle(carte).borderTopLeftRadius) || 0;

    const cloth = _tissuMod.creerCloth(canvas, {
      ...base,
      ratioCadre: l / h,
      rayon: rayonPx / Math.min(l, h),
      retard: niveau === 0 ? 0 : cotes.retard + rang * cotes.decalage,
      profondeurZ: base.profondeurZ + zRang * niveau,
    });
    if (!cloth) { canvas.remove(); continue; }   // plafond de contextes atteint

    montages.push({ carte, canvas, cloth, src: img.currentSrc || img.src });
  }

  // Textures EN PARALLÈLE. Les charger l'une après l'autre additionnait les
  // requêtes, et l'éventail restait masqué pendant toute la somme — 441 ms
  // mesurés à cache chaud, bien davantage au premier affichage.
  const chargees = await Promise.all(
    montages.map(m => m.cloth.charger(m.src).then(() => true, () => false)));
  if (gen !== _tissuGen) {
    montages.forEach(m => { m.cloth.detruire(); m.canvas.remove(); });
    return [];
  }

  montages.forEach((m, i) => {
    if (!chargees[i]) {                 // affiche sans CORS : repli muet
      m.cloth.detruire(); m.canvas.remove();
      return;
    }
    _tissus.push(m);
    prises.push(m.carte);
  });

  // Chaque carte se libère à la fin de SON vol : les retards diffèrent, attendre
  // la dernière garderait les premières en `overflow:visible` pour rien.
  for (const t of _tissus) {
    t.carte.classList.add('tissu-en-cours');
    t.cloth.jouer(courbe, () => {
      if (gen !== _tissuGen) return;
      _tissuLacher(t);
      _tissus = _tissus.filter(x => x !== t);
    });
  }
  return prises;
}

// ── Entrée des cartes latérales — fondu + montée ──────────────────────────
// La transformation de repos vient des règles CSS (data-niveau / data-cote).
// Elle est lue AVANT toute écriture inline : les cartes viennent d'être créées,
// la valeur calculée est donc bien celle du CSS et non une matrice déjà
// augmentée du translateY — sinon chaque rejeu décalerait un peu plus.
function _evFondu(carte, rang) {
  const niveau = +carte.dataset.niveau;
  // Même cadence que le pli du mois courant : une carte en repli ne doit pas
  // arriver sur un autre tempo que ses voisines.
  const { cotes } = _tissuReglages();
  const retard = cotes.retard + rang * cotes.decalage;
  const repos  = getComputedStyle(carte).transform;

  carte.style.transition = 'none';
  carte.style.opacity = '0';
  carte.style.transform = `${repos} translateY(${cotes.montee}px)`;
  void carte.offsetWidth;                 // reflow synchrone : départ enregistré
  carte.style.transition =
    `opacity ${cotes.duree}ms ease ${retard}ms,` +
    `transform ${cotes.duree}ms cubic-bezier(.33,0,.2,1) ${retard}ms`;
  carte.style.opacity = niveau === 2 ? '0.7' : '1';
  carte.style.transform = repos;

  // Rendre la carte au CSS une fois posée : un inline qui survit ferait mentir
  // le niveau de profondeur au prochain evFanApply (une carte passée au rang 2
  // resterait à l'opacité du centre).
  const fin = () => {
    carte.style.transition = ''; carte.style.opacity = ''; carte.style.transform = '';
  };
  carte.addEventListener('transitionend', fin, { once: true });
  setTimeout(fin, retard + cotes.duree + 200);
}

function _evRangCarte(c) {
  const niveau = +c.dataset.niveau || 0;
  return niveau === 0 ? 0 : (niveau - 1) * 2 + (+c.dataset.cote > 0 ? 1 : 0);
}

// ── Déclenchement au scroll ───────────────────────────────────────────────
// Deux conditions cumulées : l'utilisateur a défilé AU MOINS UNE FOIS, et
// l'éventail est dans la bande centrale de la fenêtre. Le premier scroll est
// mémorisé pour la session : une fois le geste fait, changer de mois ou de
// filtre rejoue l'apparition sans redemander de défiler.
let _evObs = null, _evSecours = 0, _evScrollEcoute = null;
// Substitution des affiches non texturables, lancée pendant l'escamotage.
let _evAffichesPretes = null;
let _evScrollVu = false;
// L'apparition est un ACCUEIL, pas une transition : elle se joue une seule fois
// par session, et seulement sur le mois d'ARRIVÉE. Naviguer vers un mois à venir
// montre les affiches déjà posées ; y revenir ne les rejoue pas.
// Mois d'arrivée plutôt que mois calendaire : `evMois` retombe sur le premier
// mois disponible quand le mois en cours n'a aucun évènement (cf. plus haut).
// Un test littéral sur la date du jour perdrait alors l'animation en silence.
// Dans le cas normal les deux coïncident.
let _evApparitionFaite = false, _evMoisAccueil = null;

async function evJouerApparition() {
  const fan = document.getElementById('evFan');
  if (!fan || !fan.classList.contains('ev-attente')) return;   // déjà joué
  // Verrouiller AVANT d'attendre : aucune nouvelle décision de centrage ne doit
  // démarrer pendant qu'on laisse aboutir celle déjà en vol.
  _evApparitionLancee = true;
  // Seul l'accueil se verrouille : les autres mois se rejouent à chaque visite.
  if (evMois === _evMoisAccueil) _evApparitionFaite = true;
  // La substitution d'abord : elle peut changer la source d'une <img>, donc
  // le centre à retenir. La laisser aboutir après coup texturerait l'ancienne.
  if (_evAffichesPretes) { try { await _evAffichesPretes; } catch (_) {} }
  if (_evChoixPromesse) { try { await _evChoixPromesse; } catch (_) {} }
  if (!fan.classList.contains('ev-attente')) return;
  fan.classList.remove('ev-attente');

  // Les cartes restent masquées le temps de savoir lesquelles le pli peut
  // porter : les révéler d'emblée montrerait l'affiche nette une fraction de
  // seconde avant que le tissu ne la reprenne.
  const cartes = [...fan.querySelectorAll('.ev-card')];
  cartes.forEach(c => { c.style.opacity = '0'; });

  const prises = await evTissuApparition();
  cartes.forEach(c => {
    // Le pli porte l'entrée : on rend la carte au CSS (l'image, elle, reste
    // masquée par `tissu-en-cours` tant que le canvas dessine).
    if (prises.includes(c)) c.style.opacity = '';
    // Repli — pas de WebGL, pas de CORS, ou plafond de contextes atteint :
    // fondu + montée, au même tempo. Une affiche ne reste jamais invisible.
    else _evFondu(c, _evRangCarte(c));
  });
}

function _evDesarmer() {
  if (_evObs) { _evObs.disconnect(); _evObs = null; }
  if (_evScrollEcoute) { removeEventListener('scroll', _evScrollEcoute); _evScrollEcoute = null; }
  clearTimeout(_evSecours);
}

function evPreparerApparition() {
  const fan = document.getElementById('evFan');
  if (!fan) return;
  _evDesarmer();
  // Trois cas où l'éventail se montre d'emblée, sans escamotage :
  //   • mouvement réduit ;
  //   • apparition déjà jouée dans la session — on ne rejoue pas un accueil ;
  //   • mois autre que celui d'arrivée — on y vient par navigation, les
  //     affiches doivent déjà être là.
  if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
  if (_evMoisAccueil === null) _evMoisAccueil = evMois;
  // L'ACCUEIL ne se joue qu'une fois ; la NAVIGATION se rejoue à chaque mois,
  // avec son propre réglage (cf. _tissuReglages).
  const accueil = evMois === _evMoisAccueil;
  if (accueil && _evApparitionFaite) return;

  fan.classList.add('ev-attente');

  // Pendant qu'on attend le scroll, on sonde TOUTES les affiches en mode
  // `crossOrigin` et on substitue celles qui ne passent pas. Deux effets d'une
  // même passe :
  //   • les cartes dont l'affiche n'avait pas de CORS récupèrent le pli ;
  //   • les sondes sont exactement les requêtes que fera `charger()`, donc
  //     tout tombe en cache — le montage coûtait ~1,7 s à froid sans ça.
  _evAffichesPretes = Promise.all(
    [...fan.querySelectorAll('.ev-card')].map(c => evSubstituerAffiche(c)));

  // Navigation : inutile de redemander un scroll, l'utilisateur regarde déjà
  // l'éventail — il vient d'en changer. On part dès que les affiches sont
  // résolues (préchargées pour les mois voisins, donc immédiat en pratique).
  if (!accueil) {
    _evAffichesPretes.then(evJouerApparition, evJouerApparition);
    return;
  }

  let dansLaBande = false;

  const tenter = () => {
    if (!dansLaBande || !_evScrollVu) return;
    _evDesarmer();
    evJouerApparition();
  };

  // Bande CENTRALE de la fenêtre (moitié du milieu) : l'apparition attend que
  // l'éventail y soit vraiment, pas qu'il pointe en bas de l'écran.
  _evObs = new IntersectionObserver(entrees => {
    dansLaBande = entrees.some(e => e.isIntersecting);
    tenter();
  }, { rootMargin: '-25% 0px -25% 0px', threshold: 0 });
  _evObs.observe(fan);

  _evScrollEcoute = () => { _evScrollVu = true; tenter(); };
  addEventListener('scroll', _evScrollEcoute, { passive: true });

  // Garde-fou, pour un cas et un seul : une page qui NE PEUT PAS défiler. Y
  // exiger un scroll rendrait les cartes invisibles à jamais. On lève alors la
  // condition — mais on la vérifie tard, la hauteur du document bougeant encore
  // pendant que les affiches se chargent.
  _evSecours = setTimeout(() => {
    if (document.documentElement.scrollHeight <= window.innerHeight + 4) {
      _evScrollVu = true;
      tenter();
    }
  }, 1500);
}

function evFanApply() {
  // Naviguer dans l'éventail change la carte du centre : le tissu en cours ne
  // porterait plus sur la bonne affiche, on l'interrompt.
  _tissuGen++; _tissuNettoyer();
  const cartes = document.querySelectorAll('#evFan .ev-card');
  const n = cartes.length;
  // Naviguer redistribue les data-niveau : un inline d'entrée encore posé
  // figerait l'opacité et la transformation de l'ancien rang.
  cartes.forEach(c => { c.style.transition = ''; c.style.opacity = ''; c.style.transform = ''; });
  cartes.forEach((c, i) => {
    // Décalage CIRCULAIRE (chemin le plus court) : avec 5 cartes, les 5 restent
    // toujours visibles et symétriques, les deux extrêmes au fond à 70 %. Une
    // fenêtre glissante en escamotait deux dès qu'on atteignait un bord.
    let d = i - evSelIdx;
    if (d > n / 2) d -= n;
    if (d < -n / 2) d += n;
    const niveau = Math.min(Math.abs(d), 2);
    c.classList.toggle('hidden', Math.abs(d) > 2);
    c.dataset.niveau = niveau;
    c.dataset.cote = d === 0 ? '0' : (d < 0 ? '-1' : '1');
    c.setAttribute('aria-current', d === 0 ? 'true' : 'false');
    c.tabIndex = d === 0 ? 0 : -1;
  });
  const ev = evSel[evSelIdx];
  if (!ev) return;
  const chip = evChipDates(ev, filtreCinema);
  document.getElementById('evMeta').innerHTML = `
    <div class="ev-meta-sous">${escHtml(evSousClasse(ev))}</div>
    <div class="ev-meta-titre">${escHtml(ev.titre)}</div>
    <div class="ev-meta-dates">${escHtml(evPeriodeLongue(ev, chip))}</div>`;
  document.getElementById('evFanOpen').onclick = () => openEvent(ev.cle);
}

// L'échelle de l'éventail change par paliers de largeur (--ev-u, cf. CSS). Or
// une propriété TRANSITIONNÉE dont la valeur vient d'un `var()` ne se recale pas
// quand la custom property change : la valeur spécifiée (« var(--gab-v) ») reste
// la même chaîne, le moteur ne voit aucun changement et garde la taille d'avant.
// Les cartes restaient donc au gabarit du palier précédent jusqu'au rechargement
// — sans clip pour le cacher, un débordement horizontal apparaissait.
// Retirer puis rendre `data-niveau` fait vraiment changer la règle qui matche,
// donc la valeur spécifiée : la taille se recale. `no-morph` évite que ce
// recalcul se joue en animation — redimensionner n'est pas naviguer.
function evFanResync() {
  const fan = document.getElementById('evFan');
  if (!fan || !fan.querySelector('.ev-card')) return;
  // L'échelle de l'éventail change par paliers (--ev-u) : le canvas du tissu a
  // été dimensionné pour l'ancien gabarit, il ne vaut plus rien.
  _tissuGen++; _tissuNettoyer();
  fan.classList.add('no-morph');
  fan.querySelectorAll('.ev-card').forEach(c => {
    const n = c.dataset.niveau;
    delete c.dataset.niveau;
    void c.offsetWidth;
    c.dataset.niveau = n;
  });
  void fan.offsetWidth;
  fan.classList.remove('no-morph');
}

// Sous l'affiche, la période s'écrit en toutes lettres (« Du 28 juin au 31 août »)
// là où la chip de liste doit rester compacte.
function evPeriodeLongue(ev, chip) {
  const d = chip.dates;
  if (!d.length) return ev.precision === 'saison' ? 'Cet été' : 'En cours';
  if (d.length === 1 || d[0] === d[d.length-1]) return `Le ${_evJour(d[0], true)}`;
  if (chip.mode === 'periode') return `Du ${_evJour(d[0], true)} au ${_evJour(d[d.length-1], true)}`;
  return `Les ${_evJour(d[0], true)} et ${_evJour(d[1], true)}`;
}

function evFanStep(delta) {
  const n = evSel.length;
  if (n < 2) return;
  _evNavManuelle = true;              // le choix de l'utilisateur prime désormais
  evSelIdx = ((evSelIdx + delta) % n + n) % n;   // l'éventail tourne, il ne bute pas
  evFanApply();
}
function evFanFocus(i) {
  if (i === evSelIdx) { openEvent(evSel[i].cle); return; }
  _evNavManuelle = true;
  evSelIdx = i;
  evFanApply();
}

function renderEvList(events) {
  const el = document.getElementById('evList');
  const aVenir = new Set(evAVenir(events));
  const nPasses = events.length - aVenir.size;
  const btn = document.getElementById('evPastBtn');
  btn.classList.toggle('hidden', !nPasses);
  btn.setAttribute('aria-pressed', String(evVoirPasses));
  btn.textContent = evVoirPasses ? 'Masquer les passés' : `Voir les passés (${nPasses})`;

  const tries = sortEvents(evVoirPasses ? events : [...aVenir], evMois);
  el.innerHTML = tries.map(ev => {
    const chip = evChipDates(ev, filtreCinema);
    return `<div class="ev-row${aVenir.has(ev) ? '' : ' is-passe'}" data-poster="${escAttr(evAffiche(ev) || '')}" onclick="openEvent('${esc(ev.cle)}')">
      <span class="ev-chip">${escHtml(eventDateChip(chip.dates, evMois, { mode: chip.mode, precision: ev.precision }))}</span>
      <span class="ev-cat">${escHtml(evSousClasse(ev))}</span>
      <span class="ev-sep-dot">•</span>
      <span class="ev-row-titre">${escHtml(ev.titre)}</span>
      <span class="ev-rule"></span>
      <span class="ev-plus ev-plus-sm" aria-hidden="true">
        <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M12 5v14M5 12h14"/></svg>
      </span>
    </div>`;
  }).join('');
}

// ═══════════════════════════════════════════════════════════
// ÉVÈNEMENTS — navigation (mois, type)
// ═══════════════════════════════════════════════════════════
function evMoisDispos() { return monthsWithEvents(evData, filtreCinema, filtreType); }
function evMoisSuivant() {
  const dispo = evMoisDispos();
  return dispo.find(m => m > evMois) || null;
}

function updateMonthButton() {
  const el = document.getElementById('monthBtnLabel');
  if (el) el.textContent = (evMoisLabel(evMois).split(' ')[0] || '').toUpperCase();
  const dispo = evMoisDispos();
  const prev = document.getElementById('monthNavPrev');
  const next = document.getElementById('monthNavNext');
  // Mois vides non sélectionnables : aucune affordance ne mène à un mois sans
  // évènement (ni flèche grisée, ni page vide).
  if (prev) prev.classList.toggle('show', dispo.some(m => m < evMois));
  if (next) next.classList.toggle('show', dispo.some(m => m > evMois));
}

function setEvMois(mois) {
  if (!mois || mois === evMois) return;
  evMois = mois;
  evSelIdx = 0;
  evVoirPasses = false;
  renderEvents();
  pushRoute();
}

function navMonth(delta) {
  const dispo = evMoisDispos();
  const cible = delta < 0 ? [...dispo].reverse().find(m => m < evMois) : dispo.find(m => m > evMois);
  if (cible) setEvMois(cible);
}

function evGoNextMonth() {
  const suivant = evMoisSuivant();
  if (suivant) { setEvMois(suivant); window.scrollTo({ top: 0, behavior: 'smooth' }); }
}

function buildMonthDropdown() {
  const el = document.getElementById('monthDropdown');
  if (!el) return;
  el.innerHTML = evMoisDispos().map(m => `
    <div class="day-dropdown-item${m === evMois ? ' active' : ''}" onclick="setEvMois('${m}');closeMonthDropdown()">
      <span>${evMoisLabelCap(m)}</span>
    </div>`).join('') || '<div class="day-dropdown-item">Aucun mois à venir</div>';
}

function toggleMonthDropdown() {
  const dd = document.getElementById('monthDropdown');
  dd.classList.toggle('hidden');
  if (!dd.classList.contains('hidden')) {
    buildMonthDropdown();
    const r = document.getElementById('monthBtn').getBoundingClientRect();
    dd.style.top = (r.bottom + 8) + 'px';
    dd.style.left = Math.max(8, Math.min(r.left, window.innerWidth - 236)) + 'px';
  }
  document.getElementById('monthBtn').setAttribute('aria-expanded',
    String(!dd.classList.contains('hidden')));
}
function closeMonthDropdown() {
  document.getElementById('monthDropdown')?.classList.add('hidden');
  document.getElementById('monthBtn')?.setAttribute('aria-expanded', 'false');
}

// Une catégorie sans évènement dans le mois affiché reste À SA PLACE mais devient
// inatteignable — la liste ne se réordonne ni ne se raccourcit d'un mois à
// l'autre, elle reste un repère stable ; seule la disponibilité change. C'est la
// même règle que les mois vides (cf. updateMonthButton), à ceci près que le mois
// vide, lui, disparaît : une flèche de navigation n'est pas un repère.
// Le périmètre compte le filtre cinéma : la catégorie doit annoncer ce que le
// clic donnerait vraiment, salle sélectionnée comprise.
function evTypeVide(type) {
  if (type === 'tous' || type === filtreType) return false; // cf. plus bas
  return !evData.some(ev => evEnScope(ev, filtreCinema, type) && evDansLeMois(ev, evMois));
}

function buildEvTypeSeg() {
  const el = document.getElementById('evTypeSeg');
  if (!el) return;
  // La catégorie ACTIVE n'est jamais désactivée : un filtre en cours doit rester
  // lisible dans la barre, même si un changement de salle vient de le vider.
  el.innerHTML = EV_TYPES.map(t => {
    const vide = evTypeVide(t.id);
    return `<button type="button" class="tb-btn${filtreType === t.id ? ' active' : ''}"${vide ? ' disabled' : ''} onclick="setFiltreType('${t.id}')">${escHtml(t.label)}</button>`;
  }).join('');
  if (window._updateTypeArrows) window._updateTypeArrows();
}

function setFiltreType(type) {
  filtreType = type;
  evSelIdx = 0;
  // Le mois affiché peut ne plus avoir d'évènement dans le nouveau périmètre.
  const dispo = evMoisDispos();
  if (dispo.length && !dispo.includes(evMois)) evMois = dispo[0];
  renderEvents();
  pushRoute();
}

// Mobile : swipe horizontal sur l'éventail (pas de flèches à cette largeur).
function initEvFanSwipe() {
  const fan = document.getElementById('evFan');
  if (!fan) return;
  let x0 = null;
  fan.addEventListener('pointerdown', e => { x0 = e.clientX; }, { passive: true });
  fan.addEventListener('pointerup', e => {
    if (x0 === null) return;
    const dx = e.clientX - x0;
    x0 = null;
    if (Math.abs(dx) > 40) evFanStep(dx < 0 ? 1 : -1);
  }, { passive: true });
}

// Flèches ‹ › quand l'éventail a le focus (défaut clavier minimal du §8.6).
document.addEventListener('keydown', e => {
  if (currentTab !== 'events' || document.body.classList.contains('detail-open')) return;
  if (!document.activeElement?.closest?.('#evSelection')) return;
  if (e.key === 'ArrowLeft')  { evFanStep(-1); e.preventDefault(); }
  if (e.key === 'ArrowRight') { evFanStep(1);  e.preventDefault(); }
});

document.addEventListener('click', e => {
  const dd = document.getElementById('monthDropdown');
  const wrap = document.getElementById('monthGroup');
  if (dd && wrap && !wrap.contains(e.target) && !dd.contains(e.target)) closeMonthDropdown();
});

// ═══════════════════════════════════════════════════════════
// ÉVÈNEMENTS — niveau 2 (détail)
// Intention produit à ne pas dépasser : le niveau 2 ajoute du détail pour
// EMMENER VERS LA FICHE FILM et la réservation. Il ne rejoue pas la fiche —
// pas d'horaires, pas de bouton de résa, pas de synopsis de film.
// ═══════════════════════════════════════════════════════════
let _openEventCle = null;

// Dates d'un film de l'évènement, écrites en toutes lettres. Mêmes formes qu'au
// niveau 1, à deux réserves près (§9.3) : le mois est TOUJOURS écrit (il n'y a
// pas de mois affiché ici), et 3 dates ou plus basculent sur la période — le
// détail perdu est précisément ce que la fiche film va révéler.
function evFilmDates(dates) {
  const uniq = [...new Set(dates || [])].sort();
  if (!uniq.length) return '';
  return eventDateChip(uniq, null, {
    alwaysMonth: true, et: true, mode: uniq.length >= 3 ? 'periode' : 'liste',
  });
}

// Trois états d'affordance selon ce qui est résolu. Le troisième est le RÉGIME
// NORMAL au-delà de la semaine scrapée (les scrapers ne ramènent qu'une semaine
// de séances alors que les évènements courent sur deux mois), pas un cas dégradé.
// Dates d'un film de l'évènement : ce sont les CRÉNEAUX qui les portent (c'est
// le modèle : un créneau = une salle, une date, un film). Supabase ne renvoie
// donc aucune date sur `evenement_films` — les lire là serait un bug silencieux
// où tous les films tomberaient en « Détails de séance à venir ».
// Périmètre : toutes les dates de l'évènement, pas seulement celles du mois
// d'entrée (§9.3) — d'où l'absence de filtre par mois ici.
function evFilmToutesDates(ev, f) {
  const k = normalizeTitle(f.titre);
  const creneaux = (ev.creneaux || []).filter(c => c.date);
  let dates = creneaux.filter(c => c.titre_film && normalizeTitle(c.titre_film) === k)
                      .map(c => c.date);
  // Évènement mono-film : ses créneaux le concernent, même sans titre_film.
  if (!dates.length && (ev.films || []).length === 1) dates = creneaux.map(c => c.date);
  // Dernier recours : le film est à l'affiche quelque part et on le sait — le
  // taire serait absurde. La jointure du scraper, elle, se restreint aux salles
  // de l'évènement : un festival du Comoedia qui programme un classique joué au
  // Fourmi n'en récupère donc aucune date. Le lecteur, lui, veut savoir qu'il
  // passe, et la fiche film lui dira dans quelle salle.
  if (!dates.length) {
    const today = dKey(new Date());
    for (const connu of allFilms) {
      if (normalizeTitle(connu.titre) !== k) continue;
      for (const s of connu._sd || []) {
        const d = dKey(s.date);
        if (d >= today) dates.push(d);
      }
    }
  }
  return [...new Set([...(f.dates || []), ...dates])].sort();
}

const EV_ETAT_AVENIR = 'Détails de séance à venir';

function evFilmEtat(f, dates) {
  dates = dates || f.dates || [];
  const today = dKey(new Date());
  const futures = dates.filter(d => d >= today);
  const connu = allFilms.find(x => normalizeTitle(x.titre) === normalizeTitle(f.titre));
  if (connu && futures.length) return { label: 'Détails et séances', titre: connu.titre };
  if (dates.length && !futures.length) return { label: 'Séance passée', titre: null };
  return { label: EV_ETAT_AVENIR, titre: null };
}

function evFilmAffiche(f) {
  if (f.affiche) return f.affiche;
  const connu = allFilms.find(x => normalizeTitle(x.titre) === normalizeTitle(f.titre));
  return connu?._poster || null;
}

// Horaires d'un film qui n'a encore aucune séance au programme : on ne connaît
// que ce qu'annoncent ses évènements. `00:00` est la valeur de repli de
// `toHeure` : horaire non publié.
function evSeancesHtml(creneaux, datesConnues) {
  const jours = [...new Set([...creneaux.map(c => c.date), ...datesConnues])].sort();
  const today = dKey(new Date());
  const mention = passe => `<div class="ev-film-etat is-inactif">${passe ? 'Séance passée' : 'Séance à venir'}</div>`;
  const multiCinema = new Set(creneaux.map(c => c.cinema).filter(Boolean)).size > 1;

  return jours.map(jour => {
    const duJour = creneaux.filter(c => c.date === jour);
    const salles = [...new Set(duJour.map(c => c.cinema || ''))].sort();
    const lignes = salles.map(salle => {
      const heures = [...new Set(duJour.filter(c => (c.cinema || '') === salle)
        .map(c => (c.heure || '').slice(0, 5))
        .filter(h => h && h !== '00:00'))].sort();
      if (!heures.length) return '';
      const chips = `<span class="d-chips">${heures.map(h =>
        `<span class="d-chip${jour < today ? ' past' : ''}">${escHtml(h)}</span>`).join('')}</span>`;
      return multiCinema
        ? `<div class="d-day-row"><span class="d-cine-tag">${escHtml(SHORT_CINEMA[salle] || salle)}</span>${chips}</div>`
        : chips;
    }).join('');
    const libelle = new Date(jour + 'T00:00:00')
      .toLocaleDateString('fr-FR', { weekday:'long', day:'numeric', month:'short' });
    return `<div class="d-day"><div class="d-day-lbl">${escHtml(libelle)}</div>${lignes || mention(jour < today)}</div>`;
  }).join('') || mention(false);
}

// Fiche d'un film absent du programme, mais annoncé par un évènement qui n'est
// que lui. Les métadonnées viennent de la base quand le film y est lié ; en
// repli, l'affiche et le texte de l'évènement.
function evFicheSansSeance(titre) {
  const k = normalizeTitle(titre);
  const evs = evData.filter(ev => {
    const seul = evFilmSeul(ev);
    return seul && normalizeTitle(seul.titre) === k;
  });
  if (!evs.length) return null;
  const films = evs.map(ev => ev.films[0]);
  const meta = films.find(f => f.fiche)?.fiche || {};
  const film = toFrontendFilm({
    ...meta,
    titre: films[0].titre,
    poster: meta.poster || films.find(f => f.affiche)?.affiche
         || evs.find(ev => ev.affiche_url)?.affiche_url || null,
  });
  // Un texte qui parle de la séance va dans le bandeau, pas à la place du synopsis.
  if (!film._synopsis) {
    film._synopsis = escHtml(evs.find(ev => ev.description && !evTexteSeance(ev))?.description || '');
  }
  const creneaux = evs.flatMap(ev => ev.creneaux || [])
    .filter(c => c.date && (filtreCinema === 'tous' || c.cinema === filtreCinema));
  const dates = creneaux.length ? [] : evs.flatMap(ev => evFilmToutesDates(ev, ev.films[0]));
  film.seancesHtml = evSeancesHtml(creneaux, dates);
  return film;
}

function openEvent(cle) {
  const ev = evData.find(e => e.cle === cle);
  if (!ev) return;
  // Un évènement qui n'est qu'un film : on va droit à sa fiche.
  const seul = evFilmSeul(ev);
  if (seul) {
    const connu = allFilms.find(f => normalizeTitle(f.titre) === normalizeTitle(seul.titre));
    _openEventCle = null;
    openFilm(connu?.titre || seul.titre);
    return;
  }
  if (!document.body.classList.contains('detail-open') && !_restoring) _listScrollY = window.scrollY;
  _openEventCle = cle;
  _openFilmTitre = null;
  renderEventDetail(ev);
  // ⚠️ swTab('events') masque le panneau détail : sans ce retrait, le niveau 2
  // se rendrait dans un conteneur caché.
  document.getElementById('sidePanel').classList.remove('hidden');
  if (window.innerWidth <= 820) {
    const side = document.getElementById('sidePanel');
    side.classList.add('open');
    side.scrollTo(0, 0);
    window.scrollTo(0, 0);
  }
  pushRoute();
}

function renderEventDetail(ev) {
  const affiche = evAffiche(ev);
  // Pas de nouvel asset : on réutilise l'affiche (recadrée) ou le backdrop du
  // film. Le recadrage d'une affiche portrait est assumé.
  document.getElementById('detailVisual').innerHTML = affiche
    ? `<img class="dv-img" src="${escAttr(tmdbHiRes(affiche))}" alt="" onerror="visualFallback(this)" />`
    : '<img class="dv-img" src="assets/visual-fallback.webp" alt="" /><div class="dv-scrim"></div>';

  // Pastilles cinéma : salles DISTINCTES des créneaux, héritant du filtre actif
  // au niveau 1 (un évènement joué dans deux salles en affiche deux ; une seule
  // sous filtre).
  const cines = [...new Set((ev.creneaux || []).map(c => c.cinema).filter(Boolean))]
    .filter(c => filtreCinema === 'tous' || c === filtreCinema);
  // La forme n'est affichée que si elle APPORTE quelque chose : `festival` sur
  // un festival répéterait le type (« Festival · Festival »).
  const formeLbl = ev.forme ? EV_FORME_LABEL[ev.forme] : null;
  const typeLbl = EV_TYPE_LABEL[ev.type];
  const pills = cines.map(c => `<span class="ev-pill ev-pill-cine">${escHtml(SHORT_CINEMA[c] || c)}</span>`)
    .concat(`<span class="ev-pill">${escHtml(typeLbl)}</span>`)
    .concat(formeLbl && formeLbl !== typeLbl ? `<span class="ev-pill">${escHtml(formeLbl)}</span>` : [])
    .join('');

  // Tri par première date croissante ; les films sans date en fin de liste.
  const films = [...(ev.films || [])]
    .map(f => ({ ...f, _dates: evFilmToutesDates(ev, f) }))
    .sort((a, b) => (a._dates[0] || '9999').localeCompare(b._dates[0] || '9999'));

  // Deux sections, départagées par l'ÉTAT et non par la présence de dates : un
  // film peut avoir une date annoncée sans que la salle ait publié sa séance
  // (« Ma T'Août Première » : cinq dimanches datés, aucune séance détaillée).
  // C'est bien « détails à venir » dans les deux cas, et le titre de section
  // évite alors de répéter la mention sur chaque ligne.
  const aVenir = films.filter(f => evFilmEtat(f, f._dates).label === EV_ETAT_AVENIR);
  const programmes = films.filter(f => evFilmEtat(f, f._dates).label !== EV_ETAT_AVENIR);

  const ligne = (f, sousTitreSection) => {
    const etat = evFilmEtat(f, f._dates);
    const src = evFilmAffiche(f);
    const dates = evFilmDates(f._dates);
    // Sans affiche, la ligne se condense au lieu d'aligner un cadre vide.
    // Toute la carte ouvre la fiche quand il y en a une : le « + » n'est plus
    // qu'une affordance visuelle, comme sur les lignes de la programmation.
    const ouvre = etat.titre
      ? ` role="button" tabindex="0" onclick="openFilm('${esc(etat.titre)}')"`
      + ` onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();openFilm('${esc(etat.titre)}')}"`
      + ` aria-label="Ouvrir la fiche de ${escAttr(f.titre)}"` : '';
    return `<div class="ev-film${src ? '' : ' is-condense'}${etat.titre ? ' is-ouvrable' : ''}"${ouvre}>
      ${src ? `<div class="ev-film-visuel"><img src="${escAttr(src)}" alt="" loading="lazy" onerror="evCardFallback(this)"></div>` : ''}
      <div class="ev-film-info">
        <div class="ev-film-titre">${escHtml(f.titre)}</div>
        ${dates ? `<div class="ev-film-dates">${escHtml(dates)}</div>` : ''}
        ${etat.titre ? `<div class="ev-film-etat">${escHtml(etat.label)}</div>
          <span class="ev-plus ev-plus-sm ev-film-plus" aria-hidden="true">
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M12 5v14M5 12h14"/></svg>
          </span>`
        : (sousTitreSection ? '' : `<div class="ev-film-etat is-inactif">${escHtml(etat.label)}</div>`)}
      </div>
    </div>`;
  };

  const filmsHtml =
    (programmes.length ? `<div class="ev-films">${programmes.map(f => ligne(f, false)).join('')}</div>` : '')
    + (aVenir.length
      ? `<div class="ev-films-head">Détails des séances à venir</div>
         <div class="ev-films ev-films--condense">${aVenir.map(f => ligne(f, true)).join('')}</div>`
      : '');

  document.getElementById('detailEmpty').classList.add('hidden');
  document.querySelector('.app').classList.add('has-detail');
  document.body.classList.add('detail-open');
  const el = document.getElementById('detailContent');
  el.classList.remove('hidden');
  el.innerHTML = `
    <div class="d-hero fade">
      ${affiche ? `<img class="d-back sharp" src="${escAttr(tmdbHiRes(affiche))}" alt="" onerror="evCardFallback(this)" />`
                : '<div class="d-back-ph"></div>'}
      <div class="d-back-btn"><div class="d-back-btn-circle" onclick="closeDetail()"><svg width="16" height="16" viewBox="0 0 16 16" fill="none"><path d="M4 4l8 8M12 4l-8 8" stroke="white" stroke-width="1.75" stroke-linecap="round"/></svg></div></div>
    </div>
    <div class="d-body fade">
      <div class="d-title">${escHtml(ev.titre)}</div>
      <div class="ev-pills">${pills}</div>
      ${ev.description ? `<p class="d-synopsis">${escHtml(ev.description)}</p>` : ''}
      ${filmsHtml}
    </div>`;
}

// ═══════════════════════════════════════════════════════════
// ROUTING PAR URL
// Le parcours a trois profondeurs (niveau 1 → détail évènement → fiche film) :
// sans URL, le bouton retour quitte le site, on ne peut pas revenir au détail
// depuis la fiche film, et rien n'est partageable.
// ═══════════════════════════════════════════════════════════
let _restoring = false;

function serializeState() {
  const p = new URLSearchParams();
  if (filtreCinema !== 'tous') p.set('cine', filtreCinema);
  if (currentTab === 'events') {
    if (filtreType !== 'tous') p.set('type', filtreType);
    if (evMois) p.set('mois', evMois);
    if (_openEventCle) p.set('ev', _openEventCle);
  } else {
    if (compactView) p.set('vue', 'liste');
    if (viewMode === 'semaine') p.set('periode', '7j');
    const today = new Date(); today.setHours(0,0,0,0);
    if (!sameDay(selDate, today)) p.set('jour', dKey(selDate));
  }
  if (_openFilmTitre) p.set('film', _openFilmTitre);
  const q = p.toString();
  return `#/${currentTab === 'events' ? 'evenements' : 'seances'}${q ? '?' + q : ''}`;
}

function pushRoute(remplace) {
  if (_restoring || typeof history === 'undefined') return;
  const url = serializeState();
  if (url === location.hash) return;
  try { history[remplace ? 'replaceState' : 'pushState']({}, '', url); } catch (e) { /* file:// */ }
}

function applyState(hash) {
  const m = /^#\/(seances|evenements)(?:\?(.*))?$/.exec(hash || '');
  if (!m) return false;
  const onglet = m[1] === 'evenements' ? 'events' : 'seances';
  const p = new URLSearchParams(m[2] || '');

  _restoring = true;
  try {
    const cine = p.get('cine');
    filtreCinema = (cine && CINEMA_FILTERS.some(c => c.id === cine)) ? cine : 'tous';
    buildCinemaBar();

    currentTab = onglet;
    document.getElementById('secSeances').classList.toggle('hidden', onglet !== 'seances');
    document.getElementById('secEvents').classList.toggle('hidden', onglet !== 'events');
    document.getElementById('hTabS').classList.toggle('active', onglet === 'seances');
    document.getElementById('hTabE').classList.toggle('active', onglet === 'events');

    if (onglet === 'events') {
      const type = p.get('type');
      filtreType = EV_TYPES.some(t => t.id === type) ? type : 'tous';
      const mois = p.get('mois');
      evMois = (mois && evMoisDispos().includes(mois)) ? mois : null;
      evSelIdx = 0;
      renderEvents();
    } else {
      compactView = p.get('vue') === 'liste';
      viewMode = p.get('periode') === '7j' ? 'semaine' : 'jour';
      const jour = p.get('jour');
      const today = new Date(); today.setHours(0,0,0,0);
      const d = jour && /^\d{4}-\d{2}-\d{2}$/.test(jour) ? new Date(jour + 'T00:00:00') : today;
      selDate = d >= today ? d : today;
      document.getElementById('btnViewJour').classList.toggle('active', viewMode === 'jour');
      document.getElementById('btnViewSemaine').classList.toggle('active', viewMode === 'semaine');
      document.getElementById('btnViewStandard').classList.toggle('active', !compactView);
      document.getElementById('btnViewCompact').classList.toggle('active', compactView);
      buildPills(allFilms);
      renderFilms(allFilms);
    }
    syncToolbar();

    // Zone d'atterrissage : on ferme d'abord ce qui est ouvert, puis on rouvre
    // ce que dit l'URL. Tout ça sous `_restoring` — le FLIP mesure une carte qui
    // n'existe pas encore au chargement, et `_listScrollY` ne doit pas être
    // écrasé par le scroll (nul) de la page en cours de restauration.
    const evCle = p.get('ev');
    const film = p.get('film');
    if (document.body.classList.contains('detail-open')) closeDetail();
    _openEventCle = null;
    _openFilmTitre = null;
    document.getElementById('sidePanel').classList.toggle('hidden',
      onglet === 'events' && !evCle && !film);
    if (evCle && onglet === 'events') openEvent(evCle);
    if (film) openFilm(film);
  } finally {
    _restoring = false;
  }
  return true;
}

window.addEventListener('popstate', () => applyState(location.hash));

// ═══════════════════════════════════════════════════════════
// TABS
// ═══════════════════════════════════════════════════════════
function swTab(t) {
  currentTab = t;
  document.getElementById('secSeances').classList.toggle('hidden', t!=='seances');
  document.getElementById('secEvents') .classList.toggle('hidden', t!=='events');
  document.getElementById('hTabS').classList.toggle('active', t==='seances');
  document.getElementById('hTabE').classList.toggle('active', t==='events');
  // La barre cinémas RESTE : le filtre cinéma est commun aux deux onglets et
  // persiste au basculement (§8.3). Seuls le filtre type et le mois se
  // réinitialisent — c'est fait ici, à l'entrée dans l'onglet.
  if (t === 'events') {
    filtreType = 'tous';
    evMois = null;
    evSelIdx = 0;
    evVoirPasses = false;
    renderEvents();
  }
  document.getElementById('sidePanel').classList.toggle('hidden', t==='events' && !document.body.classList.contains('detail-open'));
  syncToolbar();
  pushRoute();
}

// ═══════════════════════════════════════════════════════════
// BOOT
// ═══════════════════════════════════════════════════════════
// ── NAV : offset du contenu (le shell est fixed) ──
function syncNavOffset() {
  const shell = document.getElementById('navShell');
  if (!shell) return;
  const wasCompact = shell.classList.contains('compact');
  shell.classList.remove('compact');
  document.body.style.paddingTop = shell.offsetHeight + 'px';
  // Gouttière = la plus large des deux extrémités du bandeau (logo / boutons).
  // En mode compact la toolbar remonte sur leur rangée : sans cette borne, elle
  // passerait dessous. Mesurée hors compact, donc au pire cas (logo agrandi).
  const brand = shell.querySelector('.header-brand');
  const droite = shell.querySelector('.nav-right');
  const gouttiere = Math.max(brand ? brand.getBoundingClientRect().width : 0,
                             droite ? droite.getBoundingClientRect().width : 0);
  shell.style.setProperty('--nav-gutter', Math.ceil(gouttiere + 24) + 'px');
  if (wasCompact) shell.classList.add('compact');
}

// ── NAV : compactage au scroll (style Airbnb) ──
// Scroll vers le bas → mode compact (icônes, une rangée) ; vers le haut → mode étendu.
function initNavScroll() {
  const shell = document.getElementById('navShell');
  let lastY = window.scrollY;
  let accum = 0; // distance cumulée dans la même direction (anti-tremblement)
  window.addEventListener('scroll', () => {
    const y = window.scrollY;
    const dy = y - lastY;
    lastY = y;
    shell.classList.toggle('scrolled', y > 4);
    if (y <= 8) { shell.classList.remove('compact'); accum = 0; return; }
    accum = (dy >= 0) === (accum >= 0) ? accum + dy : dy;
    if (accum > 24 && y > 64) shell.classList.add('compact');
    else if (accum < -24) shell.classList.remove('compact');
  }, { passive: true });
  window.addEventListener('resize', syncNavOffset);
  window.addEventListener('resize', () => requestAnimationFrame(evFanResync));
}

// ── NAV : strip cinémas — drag horizontal + flèches conditionnelles ──
function initCinemaStrip() {
  window._updateStripArrows = initStrip('cinemaBar', 'stripArrowL', 'stripArrowR');
  // Filtre par type : même composant, mêmes flèches, mêmes paramètres.
  window._updateTypeArrows = initStrip('evTypeSeg', 'evTypeArrowL', 'evTypeArrowR');
}

// Barre horizontale élastique : défilement, flèches conditionnelles (masquées
// quand tout tient ou qu'on est en butée) et drag à la souris.
function initStrip(stripId, arrLId, arrRId) {
  const strip = document.getElementById(stripId);
  const arrL = document.getElementById(arrLId);
  const arrR = document.getElementById(arrRId);
  if (!strip || !arrL || !arrR) return () => {};

  function update() {
    const max = strip.scrollWidth - strip.clientWidth;
    const cacheG = max <= 4 || strip.scrollLeft <= 4;
    const cacheD = max <= 4 || strip.scrollLeft >= max - 4;
    // Deux grammaires de flèche coexistent : `.strip-arrow` se masque par
    // `.hidden`, `.day-nav-btn` s'ouvre en largeur par `.show`. On pilote les
    // deux, ce qui laisse le choix du composant au markup.
    arrL.classList.toggle('hidden', cacheG); arrL.classList.toggle('show', !cacheG);
    arrR.classList.toggle('hidden', cacheD); arrR.classList.toggle('show', !cacheD);
  }
  strip.addEventListener('scroll', update, { passive: true });
  window.addEventListener('resize', update);
  arrL.addEventListener('click', () => strip.scrollBy({ left: -280, behavior: 'smooth' }));
  arrR.addEventListener('click', () => strip.scrollBy({ left: 280, behavior: 'smooth' }));

  // Drag-to-scroll (souris) ; le scroll tactile natif gère le mobile
  let down = false, moved = false, startX = 0, startScroll = 0;
  strip.addEventListener('pointerdown', e => {
    if (e.pointerType !== 'mouse') return;
    down = true; moved = false; startX = e.clientX; startScroll = strip.scrollLeft;
  });
  window.addEventListener('pointermove', e => {
    if (!down) return;
    const dx = e.clientX - startX;
    if (Math.abs(dx) > 6 && !moved) { moved = true; strip.classList.add('dragging'); }
    if (moved) strip.scrollLeft = startScroll - dx;
  });
  window.addEventListener('pointerup', () => {
    down = false;
    // laisse le click "avalé" par .dragging (pointer-events:none) se résoudre avant de réactiver
    setTimeout(() => strip.classList.remove('dragging'), 0);
  });
  update();
  return update;
}

async function boot() {
  updateHeaderSubtitle();
  buildCinemaBar();
  initCinemaStrip();
  initNavScroll();
  syncNavOffset();
  initEvFanSwipe();
  // Les largeurs de texte changent quand les polices arrivent : re-mesurer les
  // barres défilantes, sinon leurs flèches restent sur un calcul périmé.
  if (document.fonts?.ready) document.fonts.ready.then(() => {
    if (window._updateStripArrows) window._updateStripArrows();
    if (window._updateTypeArrows) window._updateTypeArrows();
  });
  try {
    allFilms = dedupeFilms(ensureFilms(await loadAll()));
  } catch(e) {
    console.error('[CinémasLyon] Erreur loadAll:', e);
    allFilms = ensureFilms([]);
  }
  // Liste noire des mentions, lue avant qu'une fiche puisse s'ouvrir par URL.
  // Absente ou illisible : les mentions s'affichent toutes, rien ne casse.
  try {
    const res = await fetch('./data/mentions-vides.txt');
    if (res.ok) evLireMentions(await res.text());
  } catch(e) {
    console.warn('[CinémasLyon] mentions-vides.txt non chargé :', e?.message || e);
  }
  // Les évènements se chargent APRÈS les films : le niveau 1 comme le niveau 2
  // s'appuient sur `allFilms` (affiche TMDB, résolution des séances).
  try {
    evData = dedupeEvents(await loadEvents());
  } catch(e) {
    console.error('[CinémasLyon] Erreur loadEvents:', e);
    evData = [];
  }
  renderEvents();
  document.getElementById('skeletons').remove();
  document.getElementById('btnViewJour').classList.add('active');
  document.getElementById('btnViewStandard').classList.add('active');
  syncToolbar();
  buildPills(allFilms);
  renderFilms(allFilms);

  // Lecture du hash au boot : une URL partagée (fiche film ou détail
  // d'évènement) doit restituer la bonne vue. `applyState` fait tout le travail
  // sous `_restoring`, ce qui court-circuite le FLIP et protège `_listScrollY`.
  if (!applyState(location.hash)) pushRoute(true);

  // Cliquer à côté ferme la fiche film. Deux gardes indispensables :
  // — ne rien faire si rien n'est ouvert, sinon chaque clic dans la page
  //   rejouerait `closeDetail` et restaurerait un `_listScrollY` périmé (le
  //   scroll sautait à chaque clic dans l'onglet Évènements) ;
  // — ignorer l'onglet Évènements, qui gère ses propres ouvertures : le clic
  //   qui ouvre le niveau 2 remonte jusqu'ici et le refermait dans la foulée.
  document.querySelector('.main').addEventListener('click', function(e) {
    if (!document.body.classList.contains('detail-open')) return;
    if (e.target.closest('#secEvents')) return;
    if (!e.target.closest('.film-card, .compact-row, .cw-film-label, .cw-times')) closeDetail();
  });
}

// L'écran d'arrivée, s'il a été armé par l'amorce en tête de <body>. Import
// DYNAMIQUE : le module ne pèse sur personne quand l'écran ne joue pas, et un
// échec de chargement ne doit surtout pas empêcher le site de démarrer.
// Il tourne EN PARALLÈLE de `boot()` — c'est tout l'intérêt de l'écran : il
// occupe le temps de chargement au lieu de s'y ajouter.
if (window.__introArme) {
  import('./src/intro.js')
    .then(m => m.lancerIntro({
      client: window.supabase, url: SUPABASE_URL, cle: SUPABASE_ANON_KEY,
    }))
    .catch(e => {
      console.warn('[CinémasLyon] écran d\'arrivée non chargé —', e?.message || e);
      document.documentElement.classList.remove('intro-on');
      document.getElementById('introEcran')?.remove();
    });
}

boot();
