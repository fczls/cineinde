// Copie d'essai : les données du site passées à FilmCard et SectionLabel.
function carteFilm(film, filtre, isTod) {
  const ouvrir = "openFilm('" + esc(film.titre) + "')";
  const seance = s => {
    const passee = isTod && isPast(s.h);
    const url = (ENABLE_RESA_LINKS && !passee) ? safeResaUrl(s.resa_url) : null;
    return url ? { heure: s.h, version: s.v, href: url } : { heure: s.h, version: s.v, passee, onclick: ouvrir };
  };
  const groupes = {};
  film._day.forEach(s => {
    const cle = filtre === 'tous' ? (s.cinema || film.cinema || '') : s.v;
    (groupes[cle] = groupes[cle] || []).push(s);
  });
  return FilmCard({ titre: film.titre, onclick: ouvrir, affiche: film._poster || POSTER_FALLBACK,
    infos: [(film.genres || [])[0], film.annee, film.duree ? film.duree + 'min' : null].filter(Boolean),
    realisateur: film.realisateur || undefined, acteurs: actorsTop3(film._cast) || undefined,
    seances: Object.entries(groupes).map(([cle, l]) => ({ cinema: filtre === 'tous' ? (SHORT_CINEMA[cle] || cle) : undefined, horaires: l.map(seance) })) });
}
function titreCinema(cinema) {
  if (cinema.startsWith('Lumière')) return SectionLabel({ variant: 'cinema', titre: 'Lumière', precision: (SHORT_CINEMA[cinema] || cinema.replace('Lumière ', '')) });
  return SectionLabel({ variant: 'cinema', titre: cinema === 'Le Zola' ? 'Le Zola' : 'Comédia' });
}
// Retrouve une carte ou une ligne par son titre : les composants n'ont pas de `data-t`.
function essaiFilm(classe, titre) {
  return [...document.querySelectorAll(classe)].find(c =>
    normalizeTitle(c.querySelector('.ui-film-ouvrir, .ui-row-titre').textContent) === normalizeTitle(titre));
}
