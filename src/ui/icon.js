// Icon — les pictogrammes de la bibliothèque, demandés par leur nom. Voir icon.md.
// Dessins repris du site, sur une grille 24 × 24. Couleur : celle du texte autour.

/** @typedef {'chevron-left'|'chevron-right'|'chevron-down'|'close'|'plus'|'menu'|'calendar'|'clock'|'play'|'view-cards'|'view-list'|'view-grid'|'filter'|'popcorn'|'reel'|'sparkles'|'festival'|'jeune_public'|'musique'|'monde'|'art'|'documentaire'|'patrimoine'|'rencontre'|'frisson'|'ticket'|'laurel'} IconName */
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
  clock: '<circle cx="12" cy="12" r="10"/><path d="M12 6v6l4 2"/>',
  play: '<path d="M7.5 4.5l13.5 7.5-13.5 7.5z" fill="currentColor"/>',
  'view-cards': '<rect x="3.5" y="4" width="17" height="6.5" rx="2"/><rect x="3.5" y="13.5" width="17" height="6.5" rx="2"/>',
  'view-list': '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>',
  'view-grid': '<rect x="3.5" y="3.5" width="7" height="7" rx="1.5"/><rect x="13.5" y="3.5" width="7" height="7" rx="1.5"/><rect x="3.5" y="13.5" width="7" height="7" rx="1.5"/><rect x="13.5" y="13.5" width="7" height="7" rx="1.5"/>',
  filter: '<path d="M4 5h16l-6 7v5l-4 2v-7z"/>',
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
  laurel: '<g fill="currentColor" stroke="currentColor" stroke-width=".5"><path d="M10.52 20.37A8.5 8.5 0 0 1 7.25 4.95" fill="none" stroke-width="1"/><ellipse cx="6.14" cy="19.83" rx="2.2" ry="1" transform="rotate(170 6.14 19.83)"/><ellipse cx="7.24" cy="17.77" rx="2.2" ry="1" transform="rotate(246 7.24 17.77)"/><ellipse cx="3.15" cy="16.17" rx="2.2" ry="1" transform="rotate(198 3.15 16.17)"/><ellipse cx="5.09" cy="14.86" rx="2.2" ry="1" transform="rotate(274 5.09 14.86)"/><ellipse cx="2.23" cy="11.52" rx="2.2" ry="1" transform="rotate(226 2.23 11.52)"/><ellipse cx="4.55" cy="11.28" rx="2.2" ry="1" transform="rotate(302 4.55 11.28)"/><ellipse cx="3.60" cy="6.99" rx="2.2" ry="1" transform="rotate(254 3.60 6.99)"/><ellipse cx="5.76" cy="7.87" rx="2.2" ry="1" transform="rotate(330 5.76 7.87)"/><ellipse cx="8.26" cy="4.13" rx="2.2" ry="1" transform="rotate(322 8.26 4.13)"/><g transform="matrix(-1 0 0 1 24 0)"><path d="M10.52 20.37A8.5 8.5 0 0 1 7.25 4.95" fill="none" stroke-width="1"/><ellipse cx="6.14" cy="19.83" rx="2.2" ry="1" transform="rotate(170 6.14 19.83)"/><ellipse cx="7.24" cy="17.77" rx="2.2" ry="1" transform="rotate(246 7.24 17.77)"/><ellipse cx="3.15" cy="16.17" rx="2.2" ry="1" transform="rotate(198 3.15 16.17)"/><ellipse cx="5.09" cy="14.86" rx="2.2" ry="1" transform="rotate(274 5.09 14.86)"/><ellipse cx="2.23" cy="11.52" rx="2.2" ry="1" transform="rotate(226 2.23 11.52)"/><ellipse cx="4.55" cy="11.28" rx="2.2" ry="1" transform="rotate(302 4.55 11.28)"/><ellipse cx="3.60" cy="6.99" rx="2.2" ry="1" transform="rotate(254 3.60 6.99)"/><ellipse cx="5.76" cy="7.87" rx="2.2" ry="1" transform="rotate(330 5.76 7.87)"/><ellipse cx="8.26" cy="4.13" rx="2.2" ry="1" transform="rotate(322 8.26 4.13)"/></g></g>',
  ticket: '<path transform="translate(0 2)" d="M20.4227 5.51439C20.6057 5.46536 20.7617 5.34564 20.8564 5.18158C20.9511 5.01752 20.9768 4.82256 20.9277 4.63957L20.1883 1.87978C20.0902 1.51381 19.8508 1.20179 19.5226 1.01234C19.1945 0.822905 18.8046 0.771568 18.4386 0.86963L1.87989 5.30653C1.51392 5.40459 1.2019 5.64402 1.01246 5.97214C0.823016 6.30026 0.77168 6.69019 0.869741 7.05616L1.60922 9.81595C1.65826 9.99894 1.77797 10.155 1.94203 10.2497C2.10609 10.3444 2.30106 10.3701 2.48404 10.321C3.033 10.1739 3.6179 10.2509 4.11008 10.5351C4.60226 10.8193 4.9614 11.2873 5.1085 11.8363C5.25559 12.3852 5.17858 12.9701 4.89442 13.4623C4.61026 13.9545 4.14222 14.3136 3.59327 14.4607C3.41028 14.5097 3.25427 14.6295 3.15955 14.7935C3.06483 14.9576 3.03916 15.1525 3.08819 15.3355L3.82767 18.0953C3.92574 18.4613 4.16516 18.7733 4.49328 18.9628C4.8214 19.1522 5.21134 19.2035 5.57731 19.1055L22.136 14.6686C22.502 14.5705 22.814 14.3311 23.0035 14.003C23.1929 13.6748 23.2443 13.2849 23.1462 12.9189L22.4067 10.1591C22.3577 9.97616 22.238 9.82015 22.0739 9.72543C21.9098 9.63071 21.7149 9.60504 21.5319 9.65407C20.9829 9.80116 20.398 9.72416 19.9058 9.44C19.4137 9.15584 19.0545 8.6878 18.9074 8.13884C18.7603 7.58989 18.8373 7.00498 19.1215 6.5128C19.4057 6.02062 19.8737 5.66148 20.4227 5.51439ZM4.63447 15.5867C5.37188 15.2194 5.95963 14.6085 6.29813 13.8574C6.63663 13.1063 6.70507 12.2613 6.49185 11.4656C6.27863 10.6698 5.79686 9.97226 5.12817 9.49107C4.45948 9.00988 3.645 8.77465 2.82273 8.82526L2.24964 6.68642L7.07926 5.39233L10.0372 16.4315L5.20757 17.7256L4.63447 15.5867Z" fill="currentColor" stroke="none"/>',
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
