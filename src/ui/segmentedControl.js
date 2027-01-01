// SegmentedControl — deux choix ou plus, toujours visibles, un seul actif. Voir segmentedControl.md.
// Ses choix sont des Button : charger icon.js et button.js avant.

/** @typedef {{label: string, onclick: string, disabled?: boolean}} Segment */
/** @typedef {Segment & {icon?: IconName}} SegmentLibre */
/** @typedef {Segment & {icon: IconName}} SegmentAvecIcone */
/**
 * `compact` : texte sur grand écran, icône seule sur téléphone ; chaque choix a alors une icône.
 * @typedef {{label: string, choisi: number, id?: string} & (
 *     {compact?: false, segments: [SegmentLibre, SegmentLibre, ...SegmentLibre[]]}
 *   | {compact: true, segments: [SegmentAvecIcone, SegmentAvecIcone, ...SegmentAvecIcone[]]}
 * )} SegmentedControlProps
 */

/** @param {SegmentedControlProps} props  @returns {string} */
function SegmentedControl({ label, choisi, id, compact = false, segments }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const choix = /** @type {SegmentLibre[]} */ (segments).map(({ label: nom, onclick, icon, disabled }, i) =>
    Button(/** @type {ButtonProps} */ ({ label: nom, onclick, icon, disabled, compact, variant: 'discret', pressed: i === choisi,
      iconSize: icon ? 'md' : undefined }))).join('');
  return `<div class="ui-seg ui-piste" role="group" aria-label="${txt(label)}"${id ? ` id="${txt(id)}"` : ''}>${choix}</div>`;
}

// ── Mouvement ── API d'animation du navigateur, sur transform et opacity seulement.
const SEG_COURBE = 'cubic-bezier(.33,0,.2,1)';
/** @param {Element} el */
const segAnimable = el => !!el.animate && !window.matchMedia('(prefers-reduced-motion: reduce)').matches;
/** @param {HTMLElement} seg */
const segChoix = seg => /** @type {HTMLElement[]} */ ([...seg.querySelectorAll(':scope > .ui-btn')]);

/** Déplace le choix actif : un fond glisse de l'ancien vers le nouveau.
 * @param {HTMLElement} seg  @param {Element} clic */
function choisirSegment(seg, clic) {
  const choix = segChoix(seg);
  const avant = choix.find(b => b.getAttribute('aria-pressed') === 'true');
  choix.forEach(b => b.setAttribute('aria-pressed', String(b === clic)));
  const apres = /** @type {HTMLElement} */ (clic);
  if (!avant || avant === apres || !segAnimable(seg)) return;
  seg.querySelector(':scope > .ui-seg-fond')?.remove();
  const fond = document.createElement('span');
  fond.className = 'ui-seg-fond';
  Object.assign(fond.style, { left: `${apres.offsetLeft}px`, top: `${apres.offsetTop}px`, width: `${apres.offsetWidth}px`, height: `${apres.offsetHeight}px` });
  seg.prepend(fond);
  seg.classList.add('ui-seg--glisse');
  const glisse = fond.animate([{ transform: `translateX(${avant.offsetLeft - apres.offsetLeft}px) scaleX(${avant.offsetWidth / apres.offsetWidth})` }, { transform: 'none' }],
    { duration: 260, easing: SEG_COURBE });
  glisse.onfinish = () => { fond.remove(); seg.classList.remove('ui-seg--glisse'); };
}

/** Change le contenu des choix (texte ↔ icône) : il s'efface, les choix glissent à leur place, il réapparaît.
 * @param {HTMLElement} seg  @param {boolean} replie  `true` : icônes seules, quelle que soit la largeur d'écran. */
function replierSegments(seg, replie) {
  // La dernière demande l'emporte, même si elle arrive pendant le fondu de la précédente.
  const voulu = replie ? 'oui' : 'non';
  if ((seg.dataset.replie ?? 'non') === voulu) return;
  seg.dataset.replie = voulu;
  const changer = () => seg.classList.toggle('is-replie', seg.dataset.replie === 'oui');
  if (!segAnimable(seg)) { changer(); return; }
  const contenus = segChoix(seg).map(b => /** @type {HTMLElement} */ (b.querySelector('.ui-btn-content')));
  const sorties = contenus.map(c => c.animate({ opacity: [1, 0] }, { duration: 100, fill: 'forwards' }));
  Promise.all(sorties.map(a => a.finished)).then(() => {
    const avant = segChoix(seg).map(b => b.offsetLeft);
    changer();
    segChoix(seg).forEach((b, i) => b.animate({ transform: [`translateX(${avant[i] - b.offsetLeft}px)`, 'none'] }, { duration: 260, easing: SEG_COURBE }));
    contenus.forEach(c => c.animate({ opacity: [0, 1], transform: ['scale(.85)', 'none'] }, { duration: 200, easing: SEG_COURBE }));
    sorties.forEach(a => a.cancel());
  });
}

/** Fait apparaître ou disparaître toute la bascule, selon le contexte.
 * @param {HTMLElement} seg  @param {boolean} visible */
function afficherSegments(seg, visible) {
  if (seg.hidden !== visible) return;
  if (!segAnimable(seg)) { seg.hidden = !visible; return; }
  const cache = { opacity: 0, transform: 'scale(.9)' }, montre = { opacity: 1, transform: 'none' };
  if (visible) { seg.hidden = false; seg.animate([cache, montre], { duration: 260, easing: SEG_COURBE }); return; }
  const sortie = seg.animate([montre, cache], { duration: 180, easing: SEG_COURBE, fill: 'forwards' });
  sortie.onfinish = () => { seg.hidden = true; sortie.cancel(); };
}

if (typeof document !== 'undefined') {
  // Le choix cliqué devient le seul actif.
  document.addEventListener('click', e => {
    const clic = /** @type {Element} */ (e.target).closest?.('.ui-seg > .ui-btn');
    if (!clic || /** @type {HTMLButtonElement} */ (clic).disabled || !clic.parentElement) return;
    choisirSegment(clic.parentElement, clic);
  });
}
