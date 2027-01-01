// Tabs — des onglets qui changent le contenu affiché en dessous. Voir tabs.md.
// Son pictogramme vient d'Icon : charger icon.js avant.

/**
 * @typedef {object} Onglet
 * @property {string} id  Unique dans la page.
 * @property {string} label
 * @property {string} panneau  L'id du contenu que l'onglet montre.
 * @property {IconName} [icon]  Un pictogramme à la suite du texte.
 * @property {string} [iconLabel]  Ce que le pictogramme dit, s'il apporte une information.
 */
/** @typedef {{label: string, choisi: number, onglets: [Onglet, Onglet, ...Onglet[]]}} TabsProps */

/** @param {TabsProps} props  @returns {string} */
function Tabs({ label, choisi, onglets }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const liste = onglets.map(({ id, label: nom, panneau, icon, iconLabel }, i) =>
    `<button type="button" role="tab" class="ui-tab" id="${txt(id)}" aria-controls="${txt(panneau)}" aria-selected="${i === choisi}" tabindex="${i === choisi ? 0 : -1}">`
    + txt(nom) + (icon ? Icon({ name: icon, size: 'md', label: iconLabel }) : '') + '</button>').join('');
  return `<div class="ui-tabs" role="tablist" aria-label="${txt(label)}">${liste}</div>`;
}

/** Rend `onglet` actif et montre son contenu, seul. Si la barre est collée en haut, le contenu reprend à son début.
 * @param {HTMLElement} onglet */
function choisirOnglet(onglet) {
  const barre = /** @type {HTMLElement} */ (onglet.parentElement);
  let defile = barre.parentElement;
  while (defile && !/auto|scroll/.test(getComputedStyle(defile).overflowY)) defile = defile.parentElement;
  // Mesuré avant de changer : un contenu plus court décollerait la barre.
  const colle = !!defile && barre.getBoundingClientRect().top <= defile.getBoundingClientRect().top + 1;
  for (const o of /** @type {HTMLElement[]} */ ([...barre.children])) {
    o.setAttribute('aria-selected', String(o === onglet));
    o.tabIndex = o === onglet ? 0 : -1;
    const panneau = document.getElementById(o.getAttribute('aria-controls') || '');
    if (panneau) panneau.hidden = o !== onglet;
  }
  const panneau = document.getElementById(onglet.getAttribute('aria-controls') || '');
  if (colle && defile && panneau)
    defile.scrollTop += panneau.getBoundingClientRect().top - barre.getBoundingClientRect().bottom - parseFloat(getComputedStyle(barre).marginBottom);
}

if (typeof document !== 'undefined' && document.addEventListener) {
  document.addEventListener('click', e => {
    const onglet = /** @type {HTMLElement|null} */ (/** @type {Element} */ (e.target).closest?.('.ui-tabs > .ui-tab'));
    if (onglet) choisirOnglet(onglet);
  });
  // Au clavier : les flèches passent d'un onglet à l'autre, Début et Fin vont aux extrémités.
  document.addEventListener('keydown', e => {
    const onglet = /** @type {Element} */ (e.target).closest?.('.ui-tabs > .ui-tab');
    if (!onglet?.parentElement) return;
    const tous = /** @type {HTMLElement[]} */ ([...onglet.parentElement.children]), i = tous.indexOf(/** @type {HTMLElement} */ (onglet));
    const vers = { ArrowLeft: i - 1, ArrowRight: i + 1, Home: 0, End: tous.length - 1 }[e.key];
    if (vers === undefined) return;
    e.preventDefault();
    const suivant = tous[(vers + tous.length) % tous.length];
    suivant.focus({ preventScroll: true });
    choisirOnglet(suivant);
  });
}
