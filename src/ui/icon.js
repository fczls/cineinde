// Icon — les pictogrammes de la bibliothèque, demandés par leur nom. Voir icon.md.
// Dessins repris du site, sur une grille 24 × 24. Couleur : celle du texte autour.

/** @typedef {'chevron-left'|'chevron-right'|'chevron-down'|'close'|'plus'|'menu'|'calendar'|'clock'|'play'|'view-cards'|'view-list'|'popcorn'|'reel'|'sparkles'|'festival'|'jeune_public'|'musique'|'monde'|'art'|'documentaire'|'patrimoine'|'rencontre'|'frisson'} IconName */
/**
 * @typedef {object} IconProps
 * @property {IconName} name
 * @property {'sm'|'md'|'lg'} [size]  16, 18 ou 24 px. Défaut : sm.
 * @property {string} [label]  Seulement si l'icône porte seule une information.
 */

/** @type {Record<IconName, string>} */
const ICONS = {
  'chevron-left': '<path d="M15 18l-6-6 6-6"/>',
  'chevron-right': '<path d="M9 18l6-6-6-6"/>',
  'chevron-down': '<path d="M6 9l6 6 6-6"/>',
  close: '<path d="M6 6l12 12M18 6L6 18"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  menu: '<path d="M4 6h16M4 12h16M4 18h16"/>',
  calendar: '<rect x="3" y="4" width="18" height="18" rx="2"/><path d="M16 2v4M8 2v4M3 10h18"/>',
  clock: '<circle cx="12" cy="12" r="10"/><path d="M12 2v10l6.7 3.4"/>',
  play: '<path d="M7.5 4.5l13.5 7.5-13.5 7.5z" fill="currentColor"/>',
  'view-cards': '<rect x="3.5" y="4" width="17" height="6.5" rx="2"/><rect x="3.5" y="13.5" width="17" height="6.5" rx="2"/>',
  'view-list': '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>',
  popcorn: '<circle cx="8.5" cy="7.2" r="2.2"/><circle cx="12" cy="5.6" r="2.4"/><circle cx="15.5" cy="7.2" r="2.2"/><path d="M6.6 9.4L8 21h8l1.4-11.6M10 9.5V21M14 9.5V21"/>',
  reel: '<circle cx="11" cy="11" r="8.2"/><circle cx="11" cy="11" r="1.3"/><circle cx="11" cy="6.6" r="1.6"/><circle cx="11" cy="15.4" r="1.6"/><circle cx="6.6" cy="11" r="1.6"/><circle cx="15.4" cy="11" r="1.6"/><path d="M14 18.9h7"/>',
  sparkles: '<path d="M11 3.5c.5 4.3 2.9 6.7 7 7-4.1.3-6.5 2.7-7 7-.5-4.3-2.9-6.7-7-7 4.1-.3 6.5-2.7 7-7z"/><path d="M18.5 14.5c.2 1.6 1 2.4 2.5 2.6-1.5.2-2.3 1-2.5 2.6-.2-1.6-1-2.4-2.5-2.6 1.5-.2 2.3-1 2.5-2.6z"/>',
  festival: '<path d="M12 3v18M12 3l7 4-7 4"/><path d="M6 21h12"/>',
  jeune_public: '<circle cx="12" cy="12" r="9"/><path d="M9 15c.9.9 1.9 1.3 3 1.3S14.1 15.9 15 15"/><circle cx="9.2" cy="10" r="1"/><circle cx="14.8" cy="10" r="1"/>',
  musique: '<circle cx="7" cy="17.5" r="2.5"/><circle cx="18" cy="15.5" r="2.5"/><path d="M9.5 17.5V6l11-2v11.5"/>',
  monde: '<circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3c2.6 2.7 2.6 15.3 0 18-2.6-2.7-2.6-15.3 0-18z"/>',
  art: '<path d="M12 3a9 9 0 100 18c1.4 0 2.2-1 2.2-2 0-1.5-1.4-1.7-1.4-2.9 0-.8.7-1.5 1.6-1.5H16a5 5 0 005-5c0-3.6-4-6.6-9-6.6z"/><circle cx="8" cy="11" r="1"/><circle cx="12" cy="8" r="1"/><circle cx="16" cy="10.5" r="1"/>',
  documentaire: '<rect x="3.5" y="6" width="12" height="12" rx="2"/><path d="M15.5 11l5-3v8l-5-3z"/>',
  patrimoine: '<path d="M4 10.5L12 5l8 5.5"/><path d="M6 10.5V19M10 10.5V19M14 10.5V19M18 10.5V19M4 19h16"/>',
  rencontre: '<circle cx="9" cy="9" r="3"/><path d="M3.5 19c0-3 2.5-5 5.5-5s5.5 2 5.5 5"/><path d="M16 7.5a3 3 0 010 5.4"/><path d="M17.5 19c0-1.9-.6-3.4-1.6-4.4"/>',
  frisson: '<path d="M12 3.5c-4 0-7 3-7 6.8 0 2.4 1.1 3.9 2.4 5 .8.7 1.1 1.2 1.2 2.2l.2 2h6.4l.2-2c.1-1 .4-1.5 1.2-2.2 1.3-1.1 2.4-2.6 2.4-5 0-3.8-3-6.8-7-6.8z"/><circle cx="9.4" cy="10.4" r="1.1"/><circle cx="14.6" cy="10.4" r="1.1"/>',
};

/** @param {IconProps} props  @returns {string} */
function Icon({ name, size = 'sm', label }) {
  if (!Object.prototype.hasOwnProperty.call(ICONS, name)) return '';
  const px = { sm: 16, md: 18, lg: 24 }[size];
  const lu = label
    ? `role="img" aria-label="${label.replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;')}"`
    : 'aria-hidden="true"';
  return `<svg class="ui-icon" width="${px}" height="${px}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" focusable="false" ${lu}>${ICONS[name]}</svg>`;
}
