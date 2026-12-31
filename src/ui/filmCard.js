// FilmCard — un film et ses séances du jour. Voir filmCard.md.
// Ses horaires sont des Showtime : charger showtime.js avant.

/** @typedef {ShowtimeCommun & ShowtimeCarte} FilmCardSeance */
/** @typedef {{cinema?: string, horaires: [FilmCardSeance, ...FilmCardSeance[]]}} FilmCardRangee */
/**
 * @typedef {object} FilmCardProps
 * @property {string} titre
 * @property {string} onclick  Ouvre la fiche du film.
 * @property {[FilmCardRangee, ...FilmCardRangee[]]} seances  Une rangée par cinéma, ou par version.
 * @property {string} [affiche]  Adresse de l'image.
 * @property {string[]} [infos]  Genre, année, durée.
 * @property {string} [realisateur]
 * @property {string} [acteurs]
 */

/** @param {FilmCardProps} props  @returns {string} */
function FilmCard({ titre, onclick, seances, affiche, infos = [], realisateur, acteurs }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const secours = 'assets/visual-fallback.webp';
  const rangees = seances.map(({ cinema, horaires }) => '<div class="ui-film-rangee">'
    + (cinema ? `<span class="ui-film-cinema">${txt(cinema)}</span>` : '')
    + horaires.map(s => Showtime({ ...s, film: titre, cinema })).join('') + '</div>').join('');
  return '<article class="ui-film"><span class="ui-film-halo" aria-hidden="true"></span>'
    + `<img class="ui-film-affiche" src="${txt(affiche || secours)}" alt="" loading="lazy" onerror="this.onerror=null;this.src='${secours}'">`
    + '<div class="ui-film-texte">'
    + `<h3 class="ui-film-titre"><button type="button" class="ui-film-ouvrir" onclick="${txt(onclick)}">${txt(titre)}</button></h3>`
    + (infos.length ? `<p class="ui-film-infos">${txt(infos.filter(Boolean).join(' · '))}</p>` : '')
    + (realisateur ? `<p class="ui-film-realisateur">Par ${txt(realisateur)}</p>` : '')
    + (acteurs ? `<p class="ui-film-acteurs">Avec ${txt(acteurs)}</p>` : '')
    + `</div><div class="ui-film-seances">${rangees}</div></article>`;
}

// Le halo du contour suit la souris.
if (typeof document !== 'undefined' && document.addEventListener) document.addEventListener('pointermove', e => {
  const cible = /** @type {Element} */ (e.target);
  const carte = /** @type {HTMLElement|null} */ (cible.closest && cible.closest('.ui-film'));
  if (!carte) return;
  const halo = /** @type {HTMLElement} */ (carte.querySelector('.ui-film-halo'));
  const r = carte.getBoundingClientRect();
  // le dégradé fait deux fois la carte : ce décalage amène son centre sous le curseur
  halo.style.backgroundPosition = `${e.clientX - r.left - r.width}px ${e.clientY - r.top - r.height}px`;
}, { passive: true });
