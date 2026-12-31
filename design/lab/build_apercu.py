"""Copie d'essai du site où Tag et Showtime remplacent le code actuel.

    python3 design/lab/build_apercu.py   → apercu-composants.html (non versionné)

Le site (index.html, src/) n'est pas modifié. Chaque remplacement doit trouver
exactement sa cible : si le site change, le script échoue au lieu de mentir.
"""
import re
from pathlib import Path

RACINE = Path(__file__).resolve().parents[2]
page = (RACINE / 'index.html').read_text(encoding='utf-8')


def remplacer(ancien, nouveau, n=1):
    global page
    assert page.count(ancien) == n, (ancien[:80], page.count(ancien))
    page = page.replace(ancien, nouveau)


def corps(debut, fin, nouveau):
    """Remplace une fonction, de son en-tête jusqu'au repère suivant."""
    global page
    a, b = page.index(debut), page.index(fin)
    assert a < b
    page = page[:a] + nouveau + page[b:]


# 1. Les horaires des cartes
corps('function cardSlotHtml(', '// Composant 1 — pastille de la fiche', """function cardSlotHtml(s, cls, ver, film, cinema) {
  const url = (ENABLE_RESA_LINKS && cls !== 'past') ? safeResaUrl(s.resa_url) : null;
  const commun = { heure: s.h, version: ver, film: film.titre, cinema: cinema || undefined };
  if (url) return Showtime({ ...commun, href: url });
  return Showtime({ ...commun, passee: cls === 'past', onclick: "openFilm('" + esc(film.titre) + "')" });
}

""")

# 2. Les horaires de la fiche film
corps('function detailChipHtml(', '// Clé normalisée pour déduplication', """function detailChipHtml(s, past, soon) {
  const url = (ENABLE_RESA_LINKS && !past) ? safeResaUrl(s.resa_url) : null;
  const commun = { variant: 'pastille', heure: s.h, version: s.v,
    cinema: s.cinema ? (SHORT_CINEMA[s.cinema] || s.cinema) : undefined };
  return url ? Showtime({ ...commun, href: url }) : Showtime({ ...commun, passee: !!past });
}
""")

# 3. Les horaires d'un évènement
remplacer("""`<span class="d-chip${jour < today ? ' past' : ''}">${escHtml(h)}</span>`""",
          """Showtime({ variant: 'pastille', heure: h, passee: jour < today })""")

# 4. Les étiquettes
remplacer("""<span class="ev-chip">${escHtml(eventDateChip(chip.dates, evMois, { mode: chip.mode, precision: ev.precision }))}</span>""",
          """${Tag({ variant: 'gris', label: eventDateChip(chip.dates, evMois, { mode: chip.mode, precision: ev.precision }) })}""")
remplacer("""`<span class="ev-pill ev-pill-cine">${escHtml(SHORT_CINEMA[c] || c)}</span>`""",
          """Tag({ variant: 'plein', label: SHORT_CINEMA[c] || c })""")
remplacer("""`<span class="ev-pill">${escHtml(typeLbl)}</span>`""", """Tag({ label: typeLbl })""")
remplacer("""`<span class="ev-pill">${escHtml(formeLbl)}</span>`""", """Tag({ label: formeLbl })""")

# 5. Les anciennes règles CSS disparaissent : sinon elles masqueraient les composants.
CIBLES = re.compile(r'\.(card-time-btn|slot-ver|d-chip|ev-chip|ev-pill|ev-pill-cine)(?![\w-])')
retirees = 0


def trier(m):
    global retirees
    avant, selecteurs = m.group(1), m.group(2)
    if all(CIBLES.search(s) for s in selecteurs.split(',')):
        retirees += 1
        return avant
    return m.group(0)


style = re.search(r'<style>.*?</style>', page, re.S)
sans_commentaires = re.sub(r'/\*.*?\*/', '', style.group(0), flags=re.S)
page = page.replace(style.group(0), re.sub(r'((?:^|[{}])[ \t\n]*)([^{}@<]+)\{[^{}]*\}', trier, sans_commentaires, flags=re.M))

# 6. Charger les composants
remplacer('</head>', '<link rel="stylesheet" href="src/ui/tag.css">\n<link rel="stylesheet" href="src/ui/showtime.css">\n</head>')
remplacer('<div class="nav-shell" id="navShell">',
          '<script src="src/ui/tag.js"></script>\n<script src="src/ui/showtime.js"></script>\n<div class="nav-shell" id="navShell">')

(RACINE / 'apercu-composants.html').write_text(page, encoding='utf-8')
print(f'apercu-composants.html écrit — {retirees} anciennes règles CSS retirées')
