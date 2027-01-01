// FilmVisual — le visuel de la fiche d'un film. Voir filmVisual.md.
// La croix et la bande-annonce sont des Button : charger icon.js et button.js avant.
// Les classes ui-visuel-* sont les prises des deux animations du site (l'affiche qui
// « vole », app.js ; la réduction en barre sur téléphone, demarrage.module.js).

const VISUEL_SECOURS = 'assets/visual-fallback.webp';

/**
 * @typedef {(
 *     {variant: 'affiche', image?: string|null, flou?: never, onFermer?: never, bandeAnnonce?: never, onErreur?: never}
 *   | {variant: 'entete', image?: string|null, flou?: boolean, onFermer: string, bandeAnnonce?: string|null, onErreur?: string}
 * )} FilmVisualProps
 */

/** Affiche introuvable : l'image de secours, sous un voile.
 * @param {HTMLImageElement} img */
function secoursVisuel(img) {
  img.onerror = null;
  img.src = VISUEL_SECOURS;
  if (img.parentElement && !img.parentElement.querySelector('.ui-visuel-voile'))
    img.insertAdjacentHTML('afterend', '<div class="ui-visuel-voile"></div>');
}

/** @param {FilmVisualProps} props  @returns {string} */
function FilmVisual({ variant, image, flou = false, onFermer, bandeAnnonce, onErreur }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

  if (variant === 'affiche') {
    return '<div class="ui-visuel ui-visuel--affiche">'
      + (image ? `<img class="ui-visuel-img" src="${txt(image)}" alt="" onerror="secoursVisuel(this)">`
        : `<img class="ui-visuel-img" src="${VISUEL_SECOURS}" alt=""><div class="ui-visuel-voile"></div>`)
      + '</div>';
  }

  const fond = image
    ? `<img class="ui-visuel-img${flou ? ' ui-visuel-img--flou' : ''}" src="${txt(image)}" alt=""${onErreur ? ` onerror="${txt(onErreur)}"` : ''}>`
    : '<div class="ui-visuel-vide"></div>';
  const croix = `<div class="ui-visuel-fermer">${Button({ variant: 'verre', size: 'lg', icon: 'close', iconOnly: true, label: 'Fermer la fiche', onclick: onFermer })}</div>`;
  const bande = bandeAnnonce
    ? `<div class="ui-visuel-bande">${Button({ variant: 'image', icon: 'play', label: 'Bande-annonce', href: bandeAnnonce, newTab: true })}</div>` : '';
  return `<div class="ui-visuel ui-visuel--entete">${fond}${croix}${bande}</div>`;
}
