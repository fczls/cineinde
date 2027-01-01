// EventRow — un évènement sur une ligne. Voir eventRow.md.
// Son « + » vient d'Icon : charger icon.js avant.

/**
 * @typedef {object} EventRowProps
 * @property {string} date      Pastille courte : « 5 », « 6 → 12 ».
 * @property {string} type      Ex. « Avant-première ».
 * @property {string} titre
 * @property {string} onclick   Ouvre l'évènement.
 * @property {boolean} [passe]
 * @property {string} [affiche] Son adresse, pour l'affiche que la page montre au survol.
 */

/** @param {EventRowProps} props  @returns {string} */
function EventRow({ date, type, titre, onclick, passe = false, affiche }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  return `<button type="button" class="ui-evrow${passe ? ' ui-evrow--passe' : ''}" onclick="${txt(onclick)}" data-poster="${txt(affiche || '')}">`
    + `<span class="ui-evrow-date">${txt(date)}</span>`
    + `<span class="ui-evrow-type">${txt(type)}</span>`
    + '<span class="ui-evrow-point" aria-hidden="true">•</span>'
    + `<span class="ui-evrow-titre">${txt(titre)}</span>`
    + '<span class="ui-evrow-filet" aria-hidden="true"></span>'
    + `<span class="ui-evrow-plus">${Icon({ name: 'plus' })}</span></button>`;
}
