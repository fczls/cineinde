// ListRow — un film sur une ligne, avec ses heures. Voir listRow.md.

/**
 * @typedef {object} ListRowProps
 * @property {string} titre
 * @property {[string, ...string[]]} horaires  Ex. « 18:00 », affiché « 18h00 ».
 * @property {string} onclick  Ouvre la fiche du film.
 * @property {string} [affiche]  Son adresse, pour l'affiche que la page montre au survol.
 */

/** @param {ListRowProps} props  @returns {string} */
function ListRow({ titre, horaires, onclick, affiche }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  return `<button type="button" class="ui-row" onclick="${txt(onclick)}" data-poster="${txt(affiche || '')}">`
    + `<span class="ui-row-titre">${txt(titre)}</span>`
    + '<span class="ui-row-place" aria-hidden="true"></span>'
    + `<span class="ui-row-horaires">${txt(horaires.map(h => h.replace(':', 'h')).join(' · '))}</span></button>`;
}
