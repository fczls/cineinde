// Button — le bouton de la bibliothèque. Rend du HTML (comme le reste du front).
// Les types ci-dessous sont vérifiés par `npm run types`.

// Les combinaisons interdites sont refusées par les types : voir button.md.
/**
 * @typedef {object} ButtonCommun
 * @property {string} label  Toujours requis : texte visible, ou nom lu par les lecteurs d'écran si `iconOnly`.
 * @property {boolean} [disabled]
 * @property {string} [id]
 * @property {string} [onclick]
 * @property {Record<`data-${string}` | `aria-${string}`, string>} [attrs]  Ni `class` ni `style`.
 */
/**
 * `suffixIcon` : un second picto après le texte, masqué quand le bouton passe en icône seule.
 * Contenu et taille (32, 40, 48 ou 72 px ; défaut md). `iconSize` : 16 (sm) ou 18 px (md). `icon` : un nom d'`Icon`,
 * pas un dessin collé. `iconEnd` : icône après le texte. `xl` : icône seule.
 * @typedef {(
 *     {size?: 'xs'|'md'|'lg', icon: IconName, iconSize?: 'sm'|'md', iconOnly: true, iconEnd?: never, compact?: never, suffixIcon?: never}
 *   | {size?: 'md', icon: IconName, iconSize?: 'sm'|'md', iconOnly?: false, iconEnd?: never, compact: true, suffixIcon?: IconName}
 *   | {size?: 'xs'|'md'|'lg', icon: IconName, iconSize?: 'sm'|'md', iconOnly?: false, iconEnd?: boolean, compact?: never, suffixIcon?: IconName}
 *   | {size?: 'xs'|'md'|'lg', icon?: never, iconSize?: never, iconOnly?: false, iconEnd?: never, compact?: never, suffixIcon?: IconName}
 *   | {size: 'xl', icon: IconName, iconSize?: never, iconOnly: true, iconEnd?: never, compact?: never, suffixIcon?: never}
 * )} ButtonContenu
 */
/**
 * Variante (défaut : contour). `pressed` : bouton à deux états (filtre, vue active).
 * @typedef {(
 *     {variant?: 'contour', pressed?: boolean, pressedStyle?: 'plein', opaque?: boolean}
 *   | {variant: 'discret', pressed?: boolean, pressedStyle?: never, opaque?: never}
 *   | {variant: 'plein'|'image'|'or'|'gris'|'verre', pressed?: never, pressedStyle?: never, opaque?: never}
 * )} ButtonApparence
 */
/**
 * Lien (`href` : http(s), chemin relatif ou ancre) ou bouton.
 * @typedef {(
 *     {href: string, newTab?: boolean, loading?: never, pressed?: never}
 *   | {href?: never, newTab?: never, loading?: boolean}
 * )} ButtonCible
 */
/** @typedef {ButtonCommun & ButtonContenu & ButtonApparence & ButtonCible} ButtonProps */

/** @param {ButtonProps} props  @returns {string} */
function Button(props) {
  const {
    label, variant = 'contour', size = 'md', icon, iconOnly = false, iconEnd = false,
    iconSize = 'sm', suffixIcon, compact = false, pressedStyle, opaque = false, pressed, disabled = false, loading = false, href, newTab = false, id, onclick, attrs = {},
  } = props;
  /** @param {string} s */
  const esc = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const inactif = disabled || loading;
  const lien = href !== undefined;

  const a = [`class="ui-btn ui-btn--${variant} ui-btn--${size}${iconOnly ? ' ui-btn--icon' : ''}${compact ? ' ui-btn--compact' : ''}${opaque ? ' ui-btn--opaque' : ''}${pressedStyle ? ' ui-btn--actif-plein' : ''}"`];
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

  const picto = icon ? `<span class="ui-btn-icon" aria-hidden="true">${Icon({ name: icon, size: size === 'xl' ? 'lg' : iconSize })}</span>` : '';
  const texte = iconOnly ? '' : `<span${compact ? ' class="ui-btn-label"' : ''}>${esc(label)}</span>`;
  const suffixe = suffixIcon && !iconOnly ? `<span class="ui-btn-suffixe" aria-hidden="true">${Icon({ name: suffixIcon, size: iconSize })}</span>` : '';
  const contenu = (iconEnd ? texte + picto : picto + texte) + suffixe;
  const roue = loading ? '<span class="ui-btn-spinner" aria-hidden="true"></span>' : '';
  const balise = lien ? 'a' : 'button';
  return `<${balise} ${a.join(' ')}><span class="ui-btn-content">${contenu}</span>${roue}</${balise}>`;
}
