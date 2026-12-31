// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
SectionLabel({ titre: 'a', accent: true });
SectionLabel({ titre: 'a', precision: 'b' });
SectionLabel({ variant: 'cinema', titre: 'a', precision: 'b', niveau: 3 });
SectionLabel({ variant: 'encart', titre: 'a' });

// Interdits
// @ts-expect-error sans titre
SectionLabel({ variant: 'encart' });
// @ts-expect-error accent hors filet
SectionLabel({ variant: 'encart', titre: 'a', accent: true });
// @ts-expect-error précision sur un encart
SectionLabel({ variant: 'encart', titre: 'a', precision: 'b' });
// @ts-expect-error niveau 1
SectionLabel({ titre: 'a', niveau: 1 });
