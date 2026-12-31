// Copie d'essai : Stepper et SegmentedControl à la place des sélecteurs du site.
// Ce qui suit « colle » les composants au code du site : chaque collage est un point d'audit.
function essaiSegments(sel, nom, compact, segments) {
  const zone = document.querySelector(sel);
  zone.classList.remove('tb-seg');
  zone.removeAttribute('role');
  zone.innerHTML = SegmentedControl({ label: nom, choisi: 0, compact,
    segments: segments.map(([, label, onclick, icon]) => ({ label, onclick, icon })) });
  // le composant n'accepte pas d'identifiant : on le pose après coup, le site le cherche
  zone.querySelectorAll('.ui-btn').forEach((b, i) => {
    b.id = segments[i][0];
    new MutationObserver(() => b.setAttribute('aria-pressed', String(b.classList.contains('active'))))
      .observe(b, { attributes: true, attributeFilter: ['class'] });
    if (i === 0) b.classList.add('active');
  });
}
function essaiPas(groupe, prefixe, nom, valeur, unite, pas, elements, choisi) {
  const zone = document.getElementById(groupe);
  zone.classList.remove('tb-date');
  zone.innerHTML = Stepper({ id: prefixe + 'Pas', label: nom, valeur, elements, choisi,
    precedent: { label: unite + ' précédent', onclick: pas + '(-1)', cache: true },
    suivant: { label: unite + ' suivant', onclick: pas + '(1)', cache: true } });
  const boutons = zone.querySelectorAll('.ui-btn');
  boutons[0].id = prefixe + 'NavPrev';
  boutons[1].id = prefixe + 'Btn';
  boutons[2].id = prefixe + 'NavNext';
  boutons[1].querySelector('.ui-btn-content > span:not(.ui-btn-icon)').id = prefixe + 'BtnLabel';
}
