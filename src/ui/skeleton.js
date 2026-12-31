// Skeleton — les cartes de film grisées affichées pendant le chargement. Voir skeleton.md.

/**
 * @typedef {object} SkeletonProps
 * @property {number} [cartes]  Nombre de cartes, 3 comme sur le site.
 * @property {string} [label]  Annonce lue par les lecteurs d'écran.
 */

/** @param {SkeletonProps} [props]  @returns {string} */
function Skeleton({ cartes = 3, label = 'Chargement des séances' } = {}) {
  const annonce = String(label).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const puce = '<span class="ui-sk-bloc ui-sk-puce"></span>';
  const carte = '<div class="ui-sk-carte" aria-hidden="true"><span class="ui-sk-bloc ui-sk-affiche"></span><div class="ui-sk-textes">'
    + '<span class="ui-sk-bloc ui-sk-ligne ui-sk-ligne--courte"></span><span class="ui-sk-bloc ui-sk-ligne ui-sk-ligne--titre"></span>'
    + `<div class="ui-sk-puces">${puce.repeat(3)}</div></div></div>`;
  return `<div class="ui-sk" role="status" aria-label="${annonce}">${carte.repeat(Math.max(1, cartes))}</div>`;
}
