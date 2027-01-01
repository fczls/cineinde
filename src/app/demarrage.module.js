// ── Réservation : transition au survol pilotée par Motion ──
// Motion (ex-framer-motion, paquet « motion ») chargé en ESM depuis jsdelivr —
// le même CDN qui sert déjà Supabase. Import dynamique : si le CDN tombe,
// le repli CSS (html:not(.motion-ready)) prend le relais sans casser la page.
// prefers-reduced-motion : on n'active pas Motion, le repli CSS fond en ~0 ms.
const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
// `animate` est partagé par les blocs ci-dessous ; il reste null si la lib n'est
// pas chargée (CDN indisponible) ou si l'utilisateur a demandé moins d'animation,
// et chaque bloc bascule alors sur son repli CSS.
let animate = null;
if (!reduce) {
  try {
    ({ animate } = await import('https://cdn.jsdelivr.net/npm/motion@12/+esm'));
    document.documentElement.classList.add('motion-ready');
  } catch (e) {
    console.warn('[CinémasLyon] Motion non chargé — repli CSS actif', e);
  }
}

if (animate) {
  {
    const SPRING = { type: 'spring', stiffness: 380, damping: 26, mass: 0.7 };
    const q = (el, sel) => el.querySelector(sel);

    // Composant 1 (pastille) : simple bascule version → billet en fondu.
    // Composant 2 (bouton carte) : morph chorégraphié — l'horaire rétrécit et
    // remonte à la place de la langue, « Réserver » + billet montent du bas.
    const enter = el => {
      if (el.classList.contains('d-chip')) {
        animate(el, { scale: 1.04 }, SPRING);
        const ver = q(el, '.dc-ver'), tkt = q(el, '.dc-tkt');
        if (ver) animate(ver, { opacity: 0 }, { duration: 0.15, ease: 'easeOut' });
        if (tkt) animate(tkt, { opacity: 1 }, { duration: 0.24, ease: 'easeOut' });
        return;
      }
      const t = q(el, '.rz-time'), v = q(el, '.rz-ver'),
            l = q(el, '.rz-lbl'), k = q(el, '.rz-tkt-wrap');
      if (t) animate(t, { y: -13, scale: 0.58, opacity: 0.5 }, SPRING);
      if (v) animate(v, { opacity: 0 }, { duration: 0.14, ease: 'easeOut' });
      if (l) animate(l, { opacity: 1 }, { duration: 0.22, ease: 'easeOut' });
      if (k) animate(k, { opacity: 1, y: 0 }, SPRING);
    };
    const leave = el => {
      if (el.classList.contains('d-chip')) {
        animate(el, { scale: 1 }, SPRING);
        const ver = q(el, '.dc-ver'), tkt = q(el, '.dc-tkt');
        if (ver) animate(ver, { opacity: 0.5 }, { duration: 0.20, ease: 'easeOut' });  // .5 = opacité de repos de la langue
        if (tkt) animate(tkt, { opacity: 0 }, { duration: 0.12, ease: 'easeOut' });
        return;
      }
      const t = q(el, '.rz-time'), v = q(el, '.rz-ver'),
            l = q(el, '.rz-lbl'), k = q(el, '.rz-tkt-wrap');
      if (t) animate(t, { y: 0, scale: 1, opacity: 1 }, SPRING);
      if (v) animate(v, { opacity: 1 }, { duration: 0.20, ease: 'easeOut' });
      if (l) animate(l, { opacity: 0 }, { duration: 0.12, ease: 'easeOut' });
      if (k) animate(k, { opacity: 0, y: 6 }, SPRING);
    };

    // Délégation sur document : survit aux re-rendus innerHTML des listes et
    // de la fiche film (les boutons sont recréés à chaque changement de jour).
    let active = null;
    document.addEventListener('pointerover', e => {
      const el = e.target.closest && e.target.closest('.js-resa');
      if (!el || el === active) return;
      if (active) leave(active);
      active = el; enter(el);
    });
    document.addEventListener('pointerout', e => {
      if (!active) return;
      const to = e.relatedTarget;
      if (to && active.contains(to)) return;                       // interne au bouton
      if (to && to.closest && to.closest('.js-resa') === active) return;
      leave(active); active = null;
    });
    // Clavier : miroir du survol pour l'accessibilité.
    document.addEventListener('focusin', e => {
      const el = e.target.closest && e.target.closest('.js-resa');
      if (!el || el === active) return;
      if (active) leave(active);
      active = el; enter(el);
    });
    document.addEventListener('focusout', e => {
      if (active && e.target === active) { leave(active); active = null; }
    });
  }
}

// ── Fiche mobile : le bloc visuel se réduit en barre au scroll ──
// Sur mobile, le panneau ne scrolle pas : c'est `.d-body` qui a le scroll interne
// (cf. DSDS « Fiche détail · Mobile »). D'où l'écoute en capture — `scroll` ne
// remonte pas, et `.d-body` est recréé à chaque renderDetail().
// L'état vit dans la classe `.hero-min` (pas dans une variable de module) : une
// fiche fraîchement rendue repart donc toujours du visuel déplié.
{
  const COLLAPSE_AT = 48, EXPAND_AT = 8;
  const SPRING = { type: 'spring', stiffness: 260, damping: 32, mass: 0.9 };
  const cssPx = (el, prop) => parseFloat(getComputedStyle(el).getPropertyValue(prop)) || 0;

  const setHeroMin = (hero, on) => {
    hero.classList.toggle('hero-min', on);
    if (!animate) return;                       // repli CSS : la classe suffit
    const back = hero.querySelector('.ui-visuel-fermer');
    const tkt  = hero.querySelector('.ui-visuel-bande');
    const minH = cssPx(hero, '--visuel-hauteur-reduite');
    animate(hero, {
      height:       (on ? minH : cssPx(hero, '--visuel-hauteur-mobile')) + 'px',
      borderRadius: (on ? minH / 2 : cssPx(hero, '--radius-2xl')) + 'px',
    }, SPRING);
    // La croix passe de 12px de marge (visuel déplié) à 4px (barre) ; la
    // bande-annonce quitte le centre pour se ranger à 4px du bord droit.
    // y = -9 et non -8 : la croix est calée sur `top:12px` (bord du bloc) alors que
    // la bande-annonce est centrée sur `top:50%` — 1px de rattrapage pour les aligner.
    if (back) animate(back, { x: on ? -8 : 0, y: on ? -9 : 0 }, SPRING);
    if (tkt)  animate(tkt, { x: on ? hero.clientWidth / 2 - tkt.offsetWidth / 2 - 4 : 0 }, SPRING);
  };

  addEventListener('scroll', e => {
    const body = e.target;
    if (!body || !body.classList || !body.classList.contains('d-body')) return;
    if (!window.matchMedia('(max-width:820px)').matches) return;
    const hero = document.querySelector('.ui-visuel--entete');
    if (!hero) return;
    const on = hero.classList.contains('hero-min');
    if (on) {
      if (body.scrollTop < EXPAND_AT) setHeroMin(hero, false);
      return;
    }
    // Ne pas réduire si les ~144px rendus au contenu suffiraient à faire
    // disparaître le scroll : le scrollTop serait écrêté sous EXPAND_AT et le
    // bloc rebondirait entre les deux états.
    const gain = cssPx(hero, '--visuel-hauteur-mobile') - cssPx(hero, '--visuel-hauteur-reduite');
    const room = body.scrollHeight - body.clientHeight;
    if (body.scrollTop > COLLAPSE_AT && room > gain + COLLAPSE_AT) setHeroMin(hero, true);
  }, true);
}
