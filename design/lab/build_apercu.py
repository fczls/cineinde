"""Copie d'essai du site où Tag, Showtime, EmptyState et Button remplacent le code actuel.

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

# 5. Les messages « rien à afficher »
a = page.index('<div class="empty-day">')
z = page.index('</div>`;', page.index('class="empty-day-btn"'))
assert page.count('<div class="empty-day">') == 1
page = page[:a] + """${EmptyState({ titre: "Plus de séances aujourd'hui",
        message: 'Toutes les projections du jour sont terminées.\\nVoici le programme de demain.',
        action: { label: tomorrowLabel, onclick: 'jumpToTomorrow()', icon: 'clock' } })}`;""" + page[z + len('</div>`;'):]
page, n = re.subn(r'`<div style="[^"`]*">(Aucune séance[^<`]*)</div>`', lambda m: "EmptyState({ titre: '" + m.group(1).rstrip('.') + "' })", page)
assert n == 4, n

# 6. Les anciennes règles CSS disparaissent : sinon elles masqueraient les composants.
CIBLES = re.compile(r'\.(card-time-btn|slot-ver|d-chip|ev-chip|ev-pill|ev-pill-cine|empty-day|empty-day-icon|empty-day-title|empty-day-sub|empty-day-btn)(?![\w-])')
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

# 7. Charger les composants
remplacer('</head>', '<link rel="stylesheet" href="src/ui/tag.css">\n<link rel="stylesheet" href="src/ui/showtime.css">\n<link rel="stylesheet" href="src/ui/emptyState.css">\n</head>')
remplacer('<div class="nav-shell" id="navShell">',
          '<script src="src/ui/tag.js"></script>\n<script src="src/ui/showtime.js"></script>\n<script src="src/ui/icon.js"></script>\n<script src="src/ui/button.js"></script>\n<script src="src/ui/emptyState.js"></script>\n<div class="nav-shell" id="navShell">')

# 8. Les boutons. L'élément reste en place (id, clic, classes d'état) : il prend
#    l'apparence d'un Button. Les anciennes règles d'apparence sont retirées, le placement reste.
BOUTONS = re.compile(r'(\.(strip-arrow|about-btn|mob-cines-btn|mob-burger|tb-btn|tb-date-btn|day-nav-btn|about-close|ev-arrow|ev-plus|ev-past-btn|ev-next|c-pill)(?![\w-])|#detailClose)')
APPARENCE = re.compile(r'^(background(-color)?|border(-color|-radius)?|color|padding(-\w+)?|font(-\w+)?|letter-spacing|text-transform|line-height|box-shadow|(-webkit-)?backdrop-filter|outline(-offset)?|gap)$')


def alleger(m):
    selecteurs = [x.strip() for x in m.group(2).split(',')]
    sujets = [re.split(r'[\s>+~]+', x)[-1] for x in selecteurs]
    if not all(BOUTONS.search(x) for x in sujets):
        return m.group(0)
    gardees = []
    for d in m.group(3).split(';'):
        prop, _, val = d.partition(':')
        prop = prop.strip()
        if prop and not APPARENCE.match(prop) and not (prop in ('width', 'height') and 'px' in val):
            gardees.append(d.strip())
    return m.group(1) + m.group(2) + '{' + ';'.join(gardees) + '}'


style = re.search(r'<style>.*?</style>', page, re.S)
page = page.replace(style.group(0), re.sub(r'((?:^|[{}])[ \t\n]*)([^{}@<]+)\{([^{}]*)\}', alleger, style.group(0), flags=re.M))
# Avant les styles du site : ses règles de placement (flèches, fiche) doivent gagner.
remplacer('<style>', '<link rel="stylesheet" href="src/ui/button.css">\n<style>')
habillage = (RACINE / 'design/lab/habiller-boutons.js').read_text(encoding='utf-8')
i = page.rindex('</body>')
page = page[:i] + '<script>\n' + habillage + '</script>\n' + page[i:]

(RACINE / 'apercu-composants.html').write_text(page, encoding='utf-8')
print(f'apercu-composants.html écrit — {retirees} anciennes règles CSS retirées')
