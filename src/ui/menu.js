// Menu — une liste de choix qui s'ouvre sous un bouton. Voir menu.md.
// Ouverture, Échap, clic à côté et retour au bouton : c'est le `popover` du navigateur.
// Son bouton est un Button : charger icon.js et button.js avant.

/**
 * @typedef {{label: string, onclick: string, numero?: number}} MenuElement
 * @typedef {{label: string, variant?: 'or'|'contour'|'discret'} & ({icon?: IconName, iconEnd?: boolean, iconOnly?: false, compact?: never} | {icon: IconName, iconOnly: true, iconEnd?: never, compact?: never} | {icon: IconName, compact: true, iconOnly?: false, iconEnd?: never})} MenuBouton
 * @typedef {object} MenuProps
 * @property {string} id  Unique dans la page.
 * @property {MenuBouton} bouton  Le bouton qui ouvre.
 * @property {[MenuElement, ...MenuElement[]]} elements
 * @property {number} [choisi]  Position (à partir de 0) du seul choix actuel.
 * @property {boolean} [chevron]  Chevron après le texte : signale une liste. Absent quand le bouton est en icône seule.
 */

/** @param {MenuProps} props  @returns {string} */
function Menu({ id, bouton, elements, choisi, chevron = false }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const liste = `${txt(id)}-liste`;
  const ouvreur = Button(/** @type {ButtonProps} */ ({ ...bouton, attrs: { 'aria-haspopup': 'true', 'aria-expanded': 'false', 'aria-controls': `${id}-liste` } }))
    .replace('<button ', `<button popovertarget="${liste}" `)
    .replace(/<\/span><\/button>$/, fin => (chevron ? `<span class="ui-menu-chevron">${Icon({ name: 'chevron-down' })}</span>` : '') + fin);
  const lignes = elements.map(({ label, onclick, numero }, i) =>
    `<button type="button" class="ui-menu-element"${i === choisi ? ' aria-current="true"' : ''} onclick="${txt(onclick)}">`
    + (numero === undefined ? '' : `<span class="ui-menu-numero" aria-hidden="true">${txt(numero)}</span>`)
    + `<span>${txt(label)}</span></button>`).join('');
  return `<div class="ui-menu" id="${txt(id)}">${ouvreur}<div class="ui-menu-liste" id="${liste}" popover>${lignes}</div></div>`;
}

if (typeof document !== 'undefined') {
  // Place la liste sous son bouton (même calcul que le site), avant qu'elle s'affiche.
  document.addEventListener('beforetoggle', e => {
    const liste = /** @type {HTMLElement} */ (e.target);
    if (!liste.classList?.contains('ui-menu-liste')) return;
    const ouvre = /** @type {ToggleEvent} */ (e).newState === 'open';
    const bouton = liste.parentElement?.querySelector('[popovertarget]');
    if (!bouton) return;
    bouton.setAttribute('aria-expanded', String(ouvre));
    if (!ouvre) return;
    const r = bouton.getBoundingClientRect();
    liste.style.top = `${r.bottom + 8}px`;
    liste.style.left = `${Math.max(8, Math.min(r.left, window.innerWidth - 236))}px`;
  }, true);
  // Choisir une ligne referme la liste.
  document.addEventListener('click', e => {
    const liste = /** @type {Element} */ (e.target).closest?.('.ui-menu-element')?.closest('.ui-menu-liste');
    if (liste?.matches(':popover-open')) /** @type {HTMLElement} */ (liste).hidePopover();
  });
}
