// Hint — une consigne courte, avec son pictogramme. Voir hint.md.
// Il utilise Icon : charger icon.js avant.

/**
 * @typedef {object} HintProps
 * @property {string} texte  La consigne, en une phrase.
 * @property {string} [note]  Une restriction, en italique à la suite.
 * @property {IconName} [icon]  Défaut : ticket.
 */

/** @param {HintProps} props  @returns {string} */
function Hint({ texte, note, icon = 'ticket' }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  return '<div class="ui-hint">'
    + `<span class="ui-hint-picto">${Icon({ name: icon, size: 'lg' })}</span>`
    + `<p class="ui-hint-texte"><span class="ui-hint-consigne">${txt(texte)}</span>`
    + (note ? `<span class="ui-hint-note">${txt(note)}</span>` : '')
    + '</p></div>';
}
