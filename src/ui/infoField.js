// InfoField — une information de la fiche d'un film, sous trois formes. Voir infoField.md.

/**
 * @typedef {object} InfoOeuvre  Le détail des prix reçus pour un film.
 * @property {string} oeuvre  Le film.
 * @property {number} total
 * @property {'recompense'|'nomination'} type
 * @property {string[]} lignes  « Meilleur film 2019 ». S'il y en a moins que `total`, le titre dit « parmi ».
 */

/**
 * @typedef {object} InfoChamp
 * @property {'champ'} [variant]  Défaut.
 * @property {string} label  L'intitulé : « Réalisation », « Année ».
 * @property {string} valeur
 * @property {never} [films]
 * @property {never} [prix]
 * @property {never} [lignes]
 */
/**
 * @typedef {object} InfoPersonne
 * @property {'personne'} variant
 * @property {string} label  Le rôle.
 * @property {string} valeur  Le nom.
 * @property {string[]} [films]  Ses autres films.
 * @property {{resume: string, oeuvres: InfoOeuvre[]}} [prix]  Le total, « 1 nomination » : au clic, le détail remplace les films.
 * @property {never} [lignes]
 */
/**
 * @typedef {object} InfoPrix
 * @property {'prix'} variant
 * @property {string} [label]  La cérémonie.
 * @property {{categorie: string, resultat: string, gagne?: boolean}[]} lignes
 * @property {never} [valeur]
 * @property {never} [films]
 * @property {never} [prix]
 */

/** @param {InfoChamp | InfoPersonne | InfoPrix} props  @returns {string} */
function InfoField(props) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

  if (props.variant === 'prix') {
    return '<div class="ui-info ui-info--prix">'
      + (props.label ? `<h4 class="ui-info-ceremonie">${txt(props.label)}</h4>` : '')
      + '<ul class="ui-info-lignes">'
      + props.lignes.map(l => `<li class="ui-info-ligne"><span class="ui-info-categorie">${txt(l.categorie)}</span>`
        + `<span class="ui-info-resultat${l.gagne ? ' ui-info-resultat--gagne' : ''}">${txt(l.resultat)}</span></li>`).join('')
      + '</ul></div>';
  }

  const tete = `<span class="ui-info-label">${txt(props.label)}</span><span class="ui-info-valeur">${txt(props.valeur)}</span>`;
  if (props.variant !== 'personne') return `<div class="ui-info ui-info--champ">${tete}</div>`;

  const { films, prix } = props;
  /** @param {InfoOeuvre} o */
  const oeuvre = o => `<h4>${Number(o.total)} ${o.type === 'recompense' ? 'récompense' : 'nomination'}${o.total > 1 ? 's' : ''} sur <i>${txt(o.oeuvre)}</i>${o.total > o.lignes.length ? ', parmi' : ''} :</h4>`
    + `<ul>${o.lignes.map(l => `<li>${txt(l)}</li>`).join('')}</ul>`;
  return `<div class="ui-info ui-info--personne"><div>${tete}`
    + (prix ? `<button type="button" class="ui-info-prix" aria-expanded="false">${txt(prix.resume)}</button>` : '')
    + '</div><div class="ui-info-colonne">'
    + (films?.length ? `<ul class="ui-info-films">${films.map(f => `<li>${txt(f)}</li>`).join('')}</ul>` : '')
    + (prix ? `<div class="ui-info-detail" hidden>${prix.oeuvres.map(oeuvre).join('')}</div>` : '')
    + '</div></div>';
}

// Films ⇄ récompenses, comme sur le site : la colonne de droite s'efface, son nouveau contenu apparaît,
// et ce qui suit glisse à sa place. L'état voulu est lu sur le bouton : un second clic l'emporte.
/** @param {HTMLElement} ligne */
async function infoFieldBascule(ligne) {
  const colonne = /** @type {HTMLElement} */ (ligne.lastElementChild);
  const appliquer = () => {
    const ouvert = ligne.querySelector('.ui-info-prix')?.getAttribute('aria-expanded') === 'true';
    const detail = /** @type {HTMLElement} */ (ligne.querySelector('.ui-info-detail'));
    const films = /** @type {HTMLElement|null} */ (ligne.querySelector('.ui-info-films'));
    detail.hidden = !ouvert;
    if (films) films.hidden = ouvert;
  };
  if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) return appliquer();
  colonne.getAnimations().forEach(a => a.cancel());
  const sortie = colonne.animate({ opacity: [1, 0], transform: ['none', 'translateY(-4px)'] },
    { duration: 220, easing: 'ease-in', fill: 'forwards' });
  try { await sortie.finished; } catch { return; }   // annulée par un nouveau clic
  /** @type {Element[]} */
  const suite = [];
  for (let el = /** @type {Element|null} */ (ligne); el && el !== document.body; el = el.parentElement)
    for (let s = el.nextElementSibling; s; s = s.nextElementSibling) suite.push(s);
  const avant = suite.map(s => s.getBoundingClientRect().top);
  appliquer();
  sortie.cancel();
  suite.forEach((s, i) => {
    const d = avant[i] - s.getBoundingClientRect().top;
    if (d) s.animate({ transform: [`translateY(${d}px)`, 'none'] }, { duration: 480, easing: 'cubic-bezier(.22,1,.36,1)' });
  });
  colonne.animate({ opacity: [0, 1], transform: ['translateY(6px)', 'none'] },
    { duration: 420, delay: 120, easing: 'ease-out', fill: 'backwards' });
}
if (typeof document !== 'undefined' && document.addEventListener) document.addEventListener('click', e => {
  const bouton = /** @type {Element} */ (e.target).closest?.('.ui-info-prix');
  if (!bouton) return;
  bouton.setAttribute('aria-expanded', String(bouton.getAttribute('aria-expanded') !== 'true'));
  infoFieldBascule(/** @type {HTMLElement} */ (bouton.closest('.ui-info--personne')));
});
