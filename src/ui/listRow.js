// ListRow — un film sur une ligne, avec ses heures. Voir listRow.md.

/**
 * @typedef {object} ListRowProps
 * @property {string} titre
 * @property {[string, ...string[]]} horaires  Ex. « 18:00 », affiché « 18h00 ».
 * @property {string} onclick  Ouvre la fiche du film.
 * @property {string} [affiche]  Montrée au survol, sur ordinateur.
 */

/** @param {ListRowProps} props  @returns {string} */
function ListRow({ titre, horaires, onclick, affiche }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const secours = 'assets/visual-fallback.webp';
  return `<button type="button" class="ui-row" onclick="${txt(onclick)}">`
    + `<span class="ui-row-titre">${txt(titre)}</span>`
    + `<span class="ui-row-place" aria-hidden="true"><img class="ui-row-affiche" data-src="${txt(affiche || secours)}" alt="" onerror="this.onerror=null;this.src='${secours}'"></span>`
    + `<span class="ui-row-horaires">${txt(horaires.map(h => h.replace(':', 'h')).join(' · '))}</span></button>`;
}

// L'affiche n'est demandée qu'au premier survol (ou focus), là où elle se voit.
if (typeof document !== 'undefined' && document.addEventListener) for (const type of ['mouseover', 'focusin']) document.addEventListener(type, e => {
  const cible = /** @type {Element} */ (e.target);
  const image = /** @type {HTMLImageElement|null} */ (cible.closest && cible.closest('.ui-row')?.querySelector('img[data-src]'));
  if (!image || !window.matchMedia('(hover: hover) and (min-width: 821px)').matches) return;
  image.src = image.dataset.src || '';
  image.removeAttribute('data-src');
});
