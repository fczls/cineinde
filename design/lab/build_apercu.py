"""Copie d'essai du site où les composants de src/ui remplacent le code actuel.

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

# 5 bis. Cartes, lignes, titres de section, chargement
def lab(nom):
    return (RACINE / 'design/lab' / nom).read_text(encoding='utf-8')


corps('const card = `<div class="film-card fade"', 'if (isTod && !pastShown', 'const card = carteFilm(film, filtreCinema, isTod);\n    ')
a = page.index('return `<div class="film-card fade"')
z = page.index("html += `<div class=\"week-day-films\">", a)
page = page[:a] + "return carteFilm(film, filtreCinema, isTod);\n      }).join('');\n      " + page[z:]
a = page.index('return `<div class="compact-row"')
z = page.index("}).join('');", a)
page = page[:a] + """return ListRow({ titre: film.titre, horaires: times.map(s => s.h), onclick: "openFilm('" + esc(film.titre) + "')", affiche: film._poster || POSTER_FALLBACK });
    """ + page[z:]
remplacer('<div class="compact-section-header">${getCinemaSectionLabel(cinema)}</div>', '${titreCinema(cinema)}')
remplacer("""<div class="week-day-header${isTod?' today':''}">${dayLabel}</div>""", '${SectionLabel({ titre: dayLabel, accent: isTod })}')
# L'enveloppe d-week-lbl reste comme repère : le code des « Coulisses » la cherche pour la masquer.
remplacer("""<div class="d-week-lbl">${film.seancesHtml ? 'Séances' : 'Prochaines séances'}</div>""", """<div class="d-week-lbl">${SectionLabel({ titre: film.seancesHtml ? 'Séances' : 'Prochaines séances', niveau: 3 })}</div>""")
remplacer('<div class="ev-films-head">Détails des séances à venir</div>', "${SectionLabel({ titre: 'Détails des séances à venir', niveau: 3 })}")
remplacer('<div class="ev-label">Sélection</div>', "<script>document.currentScript.outerHTML = SectionLabel({ variant: 'encart', titre: 'Sélection' })</script>")
remplacer('<div class="ev-label" id="evListLabel">Toute la programmation du mois</div>', "<script>document.currentScript.outerHTML = SectionLabel({ variant: 'encart', titre: 'Toute la programmation du mois' }).replace('<h2', '<h2 id=\"evListLabel\"')</script>")
a = page.index('<div class="film-list" id="skeletons">')
z = page.index('<div class="film-list hidden" id="filmList">')
page = page[:a] + '<div class="film-list" id="skeletons"></div>\n      <script>document.getElementById(\'skeletons\').innerHTML = Skeleton()</script>\n\n      ' + page[z:]

# Sans cela, le clic qui ouvre une fiche depuis une carte ou une ligne la refermait aussitôt.
remplacer("e.target.closest('.film-card, .compact-row, .cw-film-label, .cw-times')",
          "e.target.closest('.ui-film, .ui-row, .cw-film-label, .cw-times')")

# Film ouvert : le site le retrouvait par ses anciennes classes (affiche qui glisse).
corps('function _visualMorphSource(', '// Anime une affiche clonée', """function _visualMorphSource(titre) {
  const carte = titre && essaiFilm('.ui-film', titre);
  return carte ? carte.querySelector('.ui-film-affiche') : null;
}

""")
# Pas de marque « film ouvert » : la liste est masquée ou couverte tant que la fiche est affichée.
# En 7 jours, la date s'éteint.
remplacer("document.getElementById('dayBtn').classList.toggle('inactive', viewMode === 'semaine');",
          "changerStepper(document.getElementById('dayPas'), { attenue: viewMode === 'semaine' });")

# 6. Les anciennes règles CSS disparaissent : sinon elles masqueraient les composants.
CIBLES = re.compile(r'\.(film-card|card-poster-wrap|card-poster|card-body|card-header|card-title|card-meta|card-director|card-cast|card-slots|card-slot-row|card-cinema-chip|compact-row|compact-title|compact-poster-slot|compact-times|compact-section-header|sk-card|sk-poster|sk-foot|sk-line|week-day-header|ev-films-head|d-week-lbl|ev-label|card-time-btn|slot-ver|d-chip|ev-chip|ev-pill|ev-pill-cine|empty-day|empty-day-icon|empty-day-title|empty-day-sub|empty-day-btn)(?![\w-])')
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
NOMS = ['icon', 'button', 'tag', 'showtime', 'emptyState', 'menu', 'segmentedControl', 'stepper', 'sectionLabel', 'skeleton', 'filmCard', 'listRow']
feuilles = ''.join(f'<link rel="stylesheet" href="src/ui/{n}.css">\n' for n in NOMS if n != 'button')
scripts = ''.join(f'<script src="src/ui/{n}.js"></script>\n' for n in NOMS)
scripts += '<script>\n' + lab('carte-composants.js') + lab('remplacer-composants.js') + '</script>\n'
remplacer('<div class="nav-shell" id="navShell">', scripts + '<div class="nav-shell" id="navShell">')
# Stepper et SegmentedControl prennent la place du balisage, avant que le code du site ne le lise.
remplacer('<div id="aboutOverlay"', """<script>
essaiSegments('.tb-seg[aria-label="Séances ou évènements"]', 'Séances ou évènements', true, [['hTabS', 'Séances', "swTab('seances')", 'reel'], ['hTabE', 'Évènements', "swTab('events')", 'sparkles']]);
essaiSegments('#viewSeg', 'Type de vue', true, [['btnViewStandard', 'Détaillée', 'setCompactView(false)', 'view-cards'], ['btnViewCompact', 'Liste', 'setCompactView(true)', 'view-list']]);
essaiSegments('#rangeSeg', 'Période', false, [['btnViewJour', '1J', "setViewMode('jour')"], ['btnViewSemaine', '7J', "setViewMode('semaine')"]]);
essaiPas('dateGroup', 'day', 'Jour', '—', 'Jour', 'navDay', [{ label: '—', onclick: '' }], 0);
essaiPas('monthGroup', 'month', 'Mois', '—', 'Mois', 'navMonth', [{ label: '—', onclick: '' }], 0);
</script>
<div id="aboutOverlay\"""")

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
remplacer('<style>', '<link rel="stylesheet" href="src/ui/button.css">\n' + feuilles + '<style>')
habillage = (RACINE / 'design/lab/habiller-boutons.js').read_text(encoding='utf-8')
i = page.rindex('</body>')
page = page[:i] + '<script>\n' + habillage + lab('brancher-composants.js') + '</script>\n' + page[i:]

(RACINE / 'apercu-composants.html').write_text(page, encoding='utf-8')
print(f'apercu-composants.html écrit — {retirees} anciennes règles CSS retirées')
