// Stepper — recule ou avance d'un pas (jour, mois) autour d'une valeur qui ouvre sa liste. Voir stepper.md.
// Ses flèches sont des Button, sa valeur un Menu : charger icon.js, button.js et menu.js avant.

/** @typedef {{label: string, onclick: string, cache?: boolean}} StepperFleche */
/**
 * @typedef {object} StepperProps
 * @property {string} id  Unique dans la page.
 * @property {string} label  Nom du groupe, lu par les lecteurs d'écran.
 * @property {string} valeur  Ex. « AUJ 31 », « JANVIER ».
 * @property {StepperFleche} precedent  `cache` : rien avant, la flèche disparaît (jamais grisée).
 * @property {StepperFleche} suivant
 * @property {[MenuElement, ...MenuElement[]]} elements  La liste ouverte par la valeur.
 * @property {number} [choisi]
 * @property {boolean} [attenue]  La valeur ne pilote pas la page pour l'instant ; elle reste cliquable.
 */

/** @param {StepperProps} props  @returns {string} */
function Stepper({ id, label, valeur, precedent, suivant, elements, choisi, attenue = false }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  /** @param {StepperFleche} f  @param {'precedent'|'suivant'} cote  @param {IconName} icon */
  const fleche = (f, cote, icon) => `<span class="ui-step-fleche" data-cote="${cote}"${f.cache ? ' hidden' : ''}>`
    + Button({ label: f.label, onclick: f.onclick, variant: 'discret', icon, iconOnly: true }) + '</span>';
  return `<div class="ui-step ui-piste" id="${txt(id)}" role="group" aria-label="${txt(label)}">`
    + fleche(precedent, 'precedent', 'chevron-left')
    + Menu({ id: `${id}-menu`, choisi, elements, bouton: { label: valeur, variant: attenue ? 'discret' : 'or', icon: 'calendar', iconEnd: true } })
    + fleche(suivant, 'suivant', 'chevron-right')
    + '</div>';
}

// ── Mise à jour et mouvement ── API d'animation du navigateur, sur transform et opacity seulement.
const STEP_COURBE = 'cubic-bezier(.33,0,.2,1)';
/**
 * Met à jour un Stepper affiché, sans le redessiner.
 * @param {HTMLElement} el
 * @param {{valeur?: string, sens?: 1|-1, precedent?: boolean, suivant?: boolean, choisi?: number, attenue?: boolean}} etat
 *   `precedent` et `suivant` : la flèche est-elle possible. `sens` : d'où arrive la nouvelle valeur.
 */
function changerStepper(el, { valeur, sens = 1, precedent, suivant, choisi, attenue }) {
  const anime = !!el.animate && !window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const menu = /** @type {HTMLElement} */ (el.querySelector(':scope > .ui-menu'));
  const bouton = /** @type {HTMLElement} */ (menu.querySelector('.ui-btn'));
  const texte = /** @type {HTMLElement} */ (bouton.querySelector('.ui-btn-content > span:not(.ui-btn-icon)'));
  const avant = menu.offsetLeft;
  const change = valeur !== undefined && valeur !== texte.textContent;
  if (change) texte.textContent = valeur;
  if (attenue !== undefined) {
    bouton.classList.toggle('ui-btn--discret', attenue);
    bouton.classList.toggle('ui-btn--or', !attenue);
  }
  if (choisi !== undefined) menu.querySelectorAll('.ui-menu-element').forEach((ligne, i) =>
    i === choisi ? ligne.setAttribute('aria-current', 'true') : ligne.removeAttribute('aria-current'));

  for (const [cote, possible] of /** @type {const} */ ([['precedent', precedent], ['suivant', suivant]])) {
    const f = /** @type {HTMLElement} */ (el.querySelector(`:scope > [data-cote="${cote}"]`));
    if (possible === undefined || f.hidden !== possible) continue;
    // Le bouton cliqué peut disparaître : le focus passe à la valeur.
    if (!possible && f.contains(document.activeElement)) bouton.focus();
    f.hidden = !possible;
    if (possible && anime) f.animate([{ opacity: 0, transform: 'scale(.6)' }, { opacity: 1, transform: 'none' }], { duration: 280, easing: STEP_COURBE });
  }

  if (!anime) return;
  const decalage = avant - menu.offsetLeft;
  if (decalage) menu.animate({ transform: [`translateX(${decalage}px)`, 'none'] }, { duration: 350, easing: STEP_COURBE });
  if (change) texte.animate({ opacity: [0, 1], transform: [`translateX(${sens * 8}px)`, 'none'] }, { duration: 220, easing: STEP_COURBE });
}
