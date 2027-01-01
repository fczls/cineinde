// EventFilm — un film au programme d'un évènement. Voir eventFilm.md.
// Son « + » vient d'Icon : charger icon.js avant.

/**
 * @typedef {object} EventFilmProps
 * @property {string} titre
 * @property {string|null} [affiche]  Sans elle, le texte prend toute la largeur.
 * @property {string} [dates]    En toutes lettres.
 * @property {string} [etat]     Ex. : Séance au programme, Séance passée.
 * @property {string} [onclick]  Ouvre la fiche du film. Sans elle, le bloc n'est pas cliquable.
 * @property {string} [onErreur] Action si l'affiche ne charge pas.
 */

/** @param {EventFilmProps} props  @returns {string} */
function EventFilm({ titre, affiche, dates, etat, onclick, onErreur }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const visuel = affiche
    ? `<span class="ui-evfilm-visuel"><img src="${txt(affiche)}" alt="" loading="lazy"${onErreur ? ` onerror="${txt(onErreur)}"` : ''}></span>` : '';
  const contenu = visuel + '<span class="ui-evfilm-info">'
    + `<span class="ui-evfilm-titre">${txt(titre)}</span>`
    + (dates ? `<span class="ui-evfilm-dates">${txt(dates)}</span>` : '')
    + (etat ? `<span class="ui-evfilm-etat">${txt(etat)}</span>` : '')
    + (onclick ? `<span class="ui-evfilm-plus">${Icon({ name: 'plus' })}</span>` : '')
    + '</span>';
  const classe = `ui-evfilm${affiche ? '' : ' ui-evfilm--sans-affiche'}`;
  return onclick
    ? `<button type="button" class="${classe} ui-evfilm--ouvrable" onclick="${txt(onclick)}" aria-label="Ouvrir la fiche de ${txt(titre)}">${contenu}</button>`
    : `<div class="${classe}">${contenu}</div>`;
}
