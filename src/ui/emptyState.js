// EmptyState — ce qu'on affiche quand il n'y a rien à montrer. Voir emptyState.md.
// Il utilise Icon et Button : charger icon.js et button.js avant.

/**
 * @typedef {{label: string, onclick: string, icon?: IconName}} EmptyStateAction
 * @typedef {object} EmptyStateProps
 * @property {string} titre  Ce qui manque, en quelques mots.
 * @property {string} [message]  Une précision ; `\n` pour aller à la ligne.
 * @property {IconName} [icon]  Défaut : reel.
 * @property {EmptyStateAction} [action]  Un bouton, s'il y a une suite à proposer.
 */

/** @param {EmptyStateAction} action */
function emptyStateBouton({ label, onclick, icon }) {
  const commun = { label, onclick, variant: /** @type {const} */ ('plein'), size: /** @type {const} */ ('xs') };
  return icon ? Button({ ...commun, icon }) : Button(commun);
}

/** @param {EmptyStateProps} props  @returns {string} */
function EmptyState({ titre, message, icon = 'reel', action }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  return '<div class="ui-vide">'
    + `<div class="ui-vide-picto">${Icon({ name: icon, size: 'lg' })}</div>`
    + `<div class="ui-vide-titre">${txt(titre)}</div>`
    + (message ? `<div class="ui-vide-texte">${txt(message).replace(/\n/g, '<br>')}</div>` : '')
    + (action ? `<div class="ui-vide-action">${emptyStateBouton(action)}</div>` : '')
    + '</div>';
}
