// Tag — une étiquette qui informe et ne se clique pas. Voir tag.md.

/**
 * @typedef {object} TagProps
 * @property {string} label  Le texte affiché.
 * @property {'contour'|'plein'|'gris'} [variant]  Défaut : contour.
 */

/** @param {TagProps} props  @returns {string} */
function Tag({ label, variant = 'contour' }) {
  const texte = String(label).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  return `<span class="ui-tag ui-tag--${variant}">${texte}</span>`;
}
