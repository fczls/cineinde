// Podium — récompenses, nominations et sélections en trois marches. Voir podium.md.
// Sa couronne vient d'Icon : charger icon.js avant.

/**
 * @typedef {object} PodiumProps
 * @property {number} [recompenses]
 * @property {number} [nominations]
 * @property {number} [selections]
 */

/** La hauteur d'une marche dit son rang, pas la quantité. Rien à compter : rien à afficher.
 * @param {PodiumProps} props  @returns {string} */
function Podium({ recompenses = 0, nominations = 0, selections = 0 }) {
  const marches = /** @type {[number, string, string][]} */ ([
    [recompenses, 'récompense', 'recompense'],
    [nominations, 'nomination', 'nomination'],
    [selections, 'sélection', 'selection'],
  ]).map(([n, mot, rang]) => [Math.trunc(Number(n)) || 0, mot, rang])
    .filter(([n]) => Number(n) > 0)
    .map(([n, mot, rang]) => `<div class="ui-podium-marche ui-podium-marche--${rang}"><div class="ui-podium-bloc"><div class="ui-podium-dessus"></div>`
      + `<div class="ui-podium-face">${rang === 'recompense' ? `<span class="ui-podium-gravure">${Icon({ name: 'laurel' })}</span>` : ''}`
      + `<b class="ui-podium-case"><span class="ui-podium-chiffre">${n}</span></b></div></div>`
      + `<span class="ui-podium-mot">${mot}${Number(n) > 1 ? 's' : ''}</span></div>`);
  return marches.length ? `<div class="ui-podium">${marches.join('')}</div>` : '';
}
