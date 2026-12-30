// Button — le bouton de la bibliothèque. Rend du HTML (comme le reste du front).
// Les types ci-dessous sont vérifiés par `npm run types`.

/**
 * @typedef {object} ButtonProps
 * @property {string} label  Toujours requis : texte visible, ou nom lu par les lecteurs d'écran si `iconOnly`.
 * @property {'plein'|'contour'|'discret'|'image'} [variant]  Défaut : contour.
 * @property {'sm'|'md'|'lg'} [size]  36, 44 ou 48 px. Défaut : md.
 * @property {string} [icon]  SVG inline écrit par nous, jamais une donnée externe.
 * @property {boolean} [iconOnly]
 * @property {boolean} [iconEnd]  Icône après le texte.
 * @property {boolean} [pressed]  Bouton à deux états (filtre, vue active).
 * @property {boolean} [disabled]
 * @property {boolean} [loading]
 * @property {string} [href]  Rend un lien. http(s), chemin relatif ou ancre.
 * @property {boolean} [newTab]
 * @property {string} [id]
 * @property {string} [onclick]
 * @property {Record<`data-${string}` | `aria-${string}`, string>} [attrs]  Ni `class` ni `style`.
 */

/** @param {ButtonProps} props  @returns {string} */
function Button(props) {
  const {
    label, variant = 'contour', size = 'md', icon = '', iconOnly = false, iconEnd = false,
    pressed, disabled = false, loading = false, href, newTab = false, id, onclick, attrs = {},
  } = props;
  /** @param {string} s */
  const esc = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const inactif = disabled || loading;
  const lien = href !== undefined;

  const a = [`class="ui-btn ui-btn--${variant} ui-btn--${size}${iconOnly ? ' ui-btn--icon' : ''}"`];
  if (id) a.push(`id="${esc(id)}"`);
  if (lien) {
    // Un lien inactif n'a pas de `href` : il ne se suit ni au clic ni au clavier.
    if (inactif) a.push('role="link" aria-disabled="true"');
    else if (/^(https?:\/\/|\/(?!\/)|\.\/|#|[\w-]+(\.html|\/))/.test(href)) a.push(`href="${esc(href)}"`);
    if (newTab) a.push('target="_blank" rel="noopener noreferrer"');
  } else {
    a.push('type="button"');
    if (inactif) a.push('disabled');
    if (pressed !== undefined) a.push(`aria-pressed="${pressed}"`);
  }
  if (loading) a.push('aria-busy="true"');
  if (iconOnly) a.push(`aria-label="${esc(label)}"`, `title="${esc(label)}"`);
  if (onclick && !inactif) a.push(`onclick="${esc(onclick)}"`);
  for (const [nom, valeur] of Object.entries(attrs)) {
    if (/^(data|aria)-[\w-]+$/.test(nom)) a.push(`${nom}="${esc(valeur)}"`);
  }

  const picto = icon ? `<span class="ui-btn-icon" aria-hidden="true">${icon}</span>` : '';
  const texte = iconOnly ? '' : `<span>${esc(label)}</span>`;
  const contenu = iconEnd ? texte + picto : picto + texte;
  const roue = loading ? '<span class="ui-btn-spinner" aria-hidden="true"></span>' : '';
  const balise = lien ? 'a' : 'button';
  return `<${balise} ${a.join(' ')}><span class="ui-btn-content">${contenu}</span>${roue}</${balise}>`;
}
