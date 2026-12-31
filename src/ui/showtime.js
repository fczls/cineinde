// Showtime — l'horaire d'une séance. Voir showtime.md.
// Les classes internes (js-resa, rz-*, dc-*, d-chip) sont les prises que l'animation
// de survol du site (src/app/demarrage.module.js) utilise déjà : ne pas les renommer.

/**
 * @typedef {object} ShowtimeCommun
 * @property {string} heure  Ex. « 18:00 ».
 * @property {string} [version]  Ex. « VOSTFR ».
 * @property {string} [film]  Titre, lu par les lecteurs d'écran.
 * @property {string} [cinema]  Nom court, lu par les lecteurs d'écran.
 */
/** Une séance passée n'a jamais d'adresse de réservation.
 * @typedef {{href: string, passee?: false} | {href?: never, passee?: boolean}} ShowtimeResa */
/** @typedef {{variant?: 'carte'} & ({href: string, passee?: false, onclick?: never} | {href?: never, passee?: boolean, onclick: string})} ShowtimeCarte */
/** @typedef {{variant: 'pastille', onclick?: never} & ShowtimeResa} ShowtimePastille */
/** @typedef {ShowtimeCommun & (ShowtimeCarte | ShowtimePastille)} ShowtimeProps */

const BILLET = 'M20.4227 5.51439C20.6057 5.46536 20.7617 5.34564 20.8564 5.18158C20.9511 5.01752 20.9768 4.82256 20.9277 4.63957L20.1883 1.87978C20.0902 1.51381 19.8508 1.20179 19.5226 1.01234C19.1945 0.822905 18.8046 0.771568 18.4386 0.86963L1.87989 5.30653C1.51392 5.40459 1.2019 5.64402 1.01246 5.97214C0.823016 6.30026 0.77168 6.69019 0.869741 7.05616L1.60922 9.81595C1.65826 9.99894 1.77797 10.155 1.94203 10.2497C2.10609 10.3444 2.30106 10.3701 2.48404 10.321C3.033 10.1739 3.6179 10.2509 4.11008 10.5351C4.60226 10.8193 4.9614 11.2873 5.1085 11.8363C5.25559 12.3852 5.17858 12.9701 4.89442 13.4623C4.61026 13.9545 4.14222 14.3136 3.59327 14.4607C3.41028 14.5097 3.25427 14.6295 3.15955 14.7935C3.06483 14.9576 3.03916 15.1525 3.08819 15.3355L3.82767 18.0953C3.92574 18.4613 4.16516 18.7733 4.49328 18.9628C4.8214 19.1522 5.21134 19.2035 5.57731 19.1055L22.136 14.6686C22.502 14.5705 22.814 14.3311 23.0035 14.003C23.1929 13.6748 23.2443 13.2849 23.1462 12.9189L22.4067 10.1591C22.3577 9.97616 22.238 9.82015 22.0739 9.72543C21.9098 9.63071 21.7149 9.60504 21.5319 9.65407C20.9829 9.80116 20.398 9.72416 19.9058 9.44C19.4137 9.15584 19.0545 8.6878 18.9074 8.13884C18.7603 7.58989 18.8373 7.00498 19.1215 6.5128C19.4057 6.02062 19.8737 5.66148 20.4227 5.51439ZM4.63447 15.5867C5.37188 15.2194 5.95963 14.6085 6.29813 13.8574C6.63663 13.1063 6.70507 12.2613 6.49185 11.4656C6.27863 10.6698 5.79686 9.97226 5.12817 9.49107C4.45948 9.00988 3.645 8.77465 2.82273 8.82526L2.24964 6.68642L7.07926 5.39233L10.0372 16.4315L5.20757 17.7256L4.63447 15.5867Z';
const BILLET_BORD = 'M1.93387 5.50741L18.4923 1.07059C18.8049 0.986825 19.1384 1.03058 19.4187 1.1924C19.699 1.35421 19.9036 1.62115 19.9874 1.93375L20.7269 4.69381C20.7615 4.82331 20.7431 4.96138 20.6761 5.07747C20.609 5.19356 20.4987 5.27856 20.3692 5.31336C19.7669 5.47475 19.2528 5.86878 18.941 6.40882C18.6293 6.94873 18.5449 7.5903 18.7062 8.19248C18.8676 8.79481 19.2616 9.30892 19.8016 9.62071C20.3416 9.93245 20.9839 10.0167 21.5862 9.85529C21.7157 9.8207 21.8538 9.83914 21.9699 9.90616C22.086 9.97327 22.1711 10.0835 22.2058 10.213L22.9453 12.973C23.029 13.2854 22.9849 13.6184 22.8233 13.8985C22.6615 14.1787 22.3945 14.3834 22.0819 14.4671L5.52346 18.904C5.21086 18.9877 4.87736 18.944 4.59709 18.7822C4.31708 18.6204 4.11244 18.3541 4.02867 18.0417L3.28911 15.2817C3.25441 15.1522 3.27301 15.0142 3.33998 14.898C3.40701 14.7819 3.51737 14.6969 3.64681 14.6621C4.2491 14.5008 4.76324 14.1067 5.07503 13.5667C5.38682 13.0267 5.47101 12.3844 5.30961 11.7821C5.14819 11.1799 4.75427 10.6665 4.21441 10.3548C3.67438 10.043 3.03213 9.95882 2.4298 10.1202C2.3003 10.1548 2.16223 10.1364 2.04614 10.0693C1.93005 10.0023 1.84505 9.89196 1.81025 9.76252L1.0707 7.00246C0.986937 6.68986 1.03069 6.35636 1.19251 6.07609C1.35432 5.79582 1.62127 5.59117 1.93387 5.50741ZM2.66611 9.04386L2.83506 9.03297C3.60937 8.98532 4.37727 9.20706 5.00695 9.66018C5.63639 10.1132 6.08984 10.7701 6.29063 11.5192C6.49141 12.2685 6.42743 13.0647 6.1087 13.772C5.78994 14.4792 5.23554 15.0543 4.54114 15.4002L4.38963 15.4761L5.06069 17.9806L10.2922 16.5788L7.22652 5.13767L1.99505 6.53944L2.66611 9.04386Z';

// Dégradés du billet : une seule fois par page (le gabarit du site les a déjà).
function poserDegradesBillet() {
  if (document.getElementById('tkGradFill')) return;
  document.body.insertAdjacentHTML('afterbegin', '<svg width="0" height="0" style="position:absolute" aria-hidden="true" focusable="false"><defs><radialGradient id="tkGradFill" cx="0" cy="0" r="1" gradientUnits="userSpaceOnUse" gradientTransform="translate(23.1189 17.3318) rotate(-169.875) scale(31.6041 44.2457)"> <stop class="ui-billet-clair"/><stop offset="0.520136" class="ui-billet-sombre"/> </radialGradient> <linearGradient id="tkGradStroke" x1="10.1593" y1="3.08808" x2="13.8567" y2="16.887" gradientUnits="userSpaceOnUse"> <stop class="ui-billet-reflet"/><stop offset="1" class="ui-billet-reflet-fin" stop-opacity="0"/> </linearGradient></defs></svg>');
}
// Chargé dans l'en-tête, on attend la page : le gabarit a peut-être déjà ces dégradés.
if (typeof document !== 'undefined') {
  if (document.body) poserDegradesBillet();
  else document.addEventListener?.('DOMContentLoaded', poserDegradesBillet);
}

/** @param {ShowtimeProps} props  @returns {string} */
function Showtime(props) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const { heure, version = '', film, cinema, variant = 'carte', href, passee = false, onclick } = props;
  const url = !passee && href && /^(https?:\/\/|\/|#|\.)/i.test(href) ? href : null;
  const h = txt(heure), v = txt(version);
  const classes = `ui-show ui-show--${variant}${passee ? ' ui-show--passee' : ''}`;
  const lien = url ? `href="${txt(url)}" target="_blank" rel="noopener noreferrer"` : '';

  if (variant === 'pastille') {
    const contenu = `<span class="dc-time">${h}</span>`;
    if (!url) return `<div class="${classes} d-chip">${contenu}${version ? `<span class="ui-show-cv">${v}</span>` : ''}</div>`;
    const nom = 'Réserver ' + heure + (cinema ? ' · ' + cinema : '');
    return `<a class="${classes} d-chip ui-show--resa js-resa" ${lien} aria-label="${txt(nom)}">${contenu}`
      + `<span class="dc-swap"><span class="dc-ver">${v}</span><svg class="dc-tkt" width="24" height="20" viewBox="0 0 24 20" fill="none" aria-hidden="true"><path d="${BILLET}"/></svg></span></a>`;
  }

  const suite = (cinema ? (url ? ' à ' : ' · ') + cinema : '') + (film ? ' — ' + film : '');
  if (url) {
    return `<a class="${classes} ui-show--resa js-resa" ${lien} aria-label="${txt('Réserver ' + heure + suite)}" onclick="event.stopPropagation()">`
      + `<span class="rz-time">${h}</span><span class="rz-ver">${v}</span><span class="rz-lbl">Réserver</span>`
      + `<span class="rz-tkt-wrap"><svg class="rz-tkt" width="24" height="20" viewBox="0 0 24 20" fill="none" aria-hidden="true"><path d="${BILLET}" fill="url(#tkGradFill)"/><path d="${BILLET_BORD}" stroke="url(#tkGradStroke)" stroke-opacity="0.4" stroke-width="0.416667"/></svg></span></a>`;
  }
  return `<button type="button" class="${classes}" aria-label="${txt(heure + suite)}" onclick="${txt('event.stopPropagation();' + (onclick || ''))}">${h}<span class="ui-show-ver">${v}</span></button>`;
}
