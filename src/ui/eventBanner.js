// EventBanner — annonce l'évènement d'une séance. Voir eventBanner.md.
// Son chevron vient d'Icon : charger icon.js avant.

/**
 * @typedef {object} EventBannerProps
 * @property {string} nom  Le type d'évènement, ou le nom du festival.
 * @property {string} quand  Jour, heure et cinéma.
 * @property {string[]} [mentions]  Qui vient, mis en avant.
 * @property {string} [texte]  Ce qui distingue la séance.
 * @property {string[]} [autres]  Les autres dates.
 */

/** Avec un détail, le bandeau se déplie ; sans détail, c'est une ligne.
 * @param {EventBannerProps} props  @returns {string} */
function EventBanner({ nom, quand, mentions = [], texte, autres = [] }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const tete = `<span class="ui-ev-tete"><span class="ui-ev-nom">${txt(nom)}</span><span>${txt(quand)}</span></span>`;
  const detail = mentions.map(m => `<p><strong>${txt(m)}</strong></p>`).join('')
    + (texte ? `<p>${txt(texte)}</p>` : '')
    + (autres.length ? `<p>Aussi : ${autres.map(txt).join(' ; ')}</p>` : '');
  return detail
    ? `<details class="ui-ev"><summary class="ui-ev-ligne">${tete}<span class="ui-ev-chevron">${Icon({ name: 'chevron-down' })}</span></summary><div class="ui-ev-detail">${detail}</div></details>`
    : `<div class="ui-ev"><div class="ui-ev-ligne">${tete}</div></div>`;
}
