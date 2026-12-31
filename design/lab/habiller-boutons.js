// Copie d'essai : donne à chaque bouton du site l'apparence d'un Button de la bibliothèque.
(function () {
  // [sélecteur, réglages de Button]
  const FIXES = [
    ['#stripArrowL', { icon: 'chevron-left', iconOnly: true, opaque: true }],
    ['#stripArrowR', { icon: 'chevron-right', iconOnly: true, opaque: true }],
    ['.about-btn', { variant: 'gris', size: 'lg' }],
    ['#mobileCinemaBtn', { icon: 'popcorn', iconEnd: true }],
    ['#burgerBtn', { icon: 'menu', iconOnly: true }],
    ['#hTabS', { variant: 'discret', icon: 'reel', iconSize: 'md', compact: true }],
    ['#hTabE', { variant: 'discret', icon: 'sparkles', iconSize: 'md', compact: true }],
    ['#dayNavPrev', { variant: 'discret', icon: 'chevron-left', iconOnly: true }],
    ['#dayBtn', { variant: 'or', icon: 'calendar', iconEnd: true }],
    ['#dayNavNext', { variant: 'discret', icon: 'chevron-right', iconOnly: true }],
    ['#monthNavPrev', { variant: 'discret', icon: 'chevron-left', iconOnly: true }],
    ['#monthBtn', { variant: 'or', icon: 'calendar', iconEnd: true }],
    ['#monthNavNext', { variant: 'discret', icon: 'chevron-right', iconOnly: true }],
    ['#btnViewStandard', { variant: 'discret', icon: 'view-cards', iconSize: 'md', compact: true }],
    ['#btnViewCompact', { variant: 'discret', icon: 'view-list', iconSize: 'md', compact: true }],
    ['#btnViewJour', { variant: 'discret' }],
    ['#btnViewSemaine', { variant: 'discret' }],
    ['#evTypeArrowL', { variant: 'discret', icon: 'chevron-left', iconOnly: true }],
    ['#evTypeArrowR', { variant: 'discret', icon: 'chevron-right', iconOnly: true }],
    ['.about-close', { icon: 'close', iconOnly: true }],
    ['#evFanPrev', { icon: 'chevron-left', iconOnly: true, iconSize: 'md' }],
    ['#evFanOpen', { variant: 'gris', size: 'xl', icon: 'plus', iconOnly: true }],
    ['#evFanNext', { icon: 'chevron-right', iconOnly: true, iconSize: 'md' }],
    ['#evPastBtn', {}],
    ['#evNextMonth', { variant: 'gris', size: 'lg' }],
    ['#detailClose', { variant: 'verre', size: 'lg', icon: 'close', iconOnly: true }],
  ];
  // Boutons réécrits par le site à chaque affichage
  const GENERES = [
    ['#cinemaBar', '.c-pill', { size: 'lg', pressedStyle: 'plein' }],
    ['#evTypeSeg', '.tb-btn', { variant: 'discret' }],
  ];
  const BASCULES = '#hTabS,#hTabE,#btnViewStandard,#btnViewCompact,#btnViewJour,#btnViewSemaine,.c-pill,#evTypeSeg .tb-btn';

  function habiller(el, reglages) {
    if (el.classList.contains('ui-btn')) return;
    const libelle = el.querySelector('span[id$="Label"], .tb-lbl');
    // Le texte visible d'abord ; les boutons à icône seule prennent leur nom accessible.
    const texte = (libelle || el).textContent.trim() || el.getAttribute('aria-label') || el.getAttribute('title') || '';
    const t = document.createElement('template');
    t.innerHTML = Button(Object.assign({ label: texte }, reglages));
    const modele = /** @type {HTMLElement} */ (t.content.firstElementChild);
    el.classList.add(...modele.classList);
    el.innerHTML = modele.innerHTML;
    // Le site écrit dans ces éléments : ils gardent leur identifiant et leur classe.
    const span = el.querySelector('.ui-btn-content > span:not(.ui-btn-icon)');
    if (libelle && span) { span.id = libelle.id; span.classList.add(...libelle.classList); }
    const icone = el.querySelector('.ui-btn-icon');
    if (icone && el.matches('.has-ico')) icone.classList.add('tb-ico');
    if (el.matches(BASCULES)) {
      const suivre = () => el.setAttribute('aria-pressed', String(el.classList.contains('active')));
      suivre();
      new MutationObserver(suivre).observe(el, { attributes: true, attributeFilter: ['class'] });
    }
  }

  FIXES.forEach(([sel, r]) => { const el = document.querySelector(sel); if (el) habiller(el, r); });
  GENERES.forEach(([zone, sel, r]) => {
    const z = document.querySelector(zone);
    const tout = () => z.querySelectorAll(sel).forEach(el => habiller(el, r));
    tout();
    new MutationObserver(tout).observe(z, { childList: true });
  });
  // Les largeurs ont changé : le site recalcule ses flèches de défilement.
  window.dispatchEvent(new Event('resize'));
})();
