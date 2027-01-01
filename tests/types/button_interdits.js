// Jamais exécuté : lu par `npm run types`. Chaque ligne sous @ts-expect-error DOIT être
// refusée ; si les types la laissent passer, la vérification échoue.

// Permis
Button({ label: 'a' });
Button({ label: 'a', variant: 'plein', loading: true });
Button({ label: 'a', pressed: true });
Button({ label: 'a', icon: 'plus', iconOnly: true, size: 'xl' });
Button({ label: 'a', icon: 'plus', iconEnd: true });
Button({ label: 'a', href: '/x', newTab: true, disabled: true });
Button({ label: 'a', pressed: true, pressedStyle: 'plein' });
Button({ label: 'a', icon: 'reel', compact: true });
Button({ label: 'a', icon: 'close', iconOnly: true, opaque: true });
Button({ label: 'a', icon: 'filter', compact: true, suffixIcon: 'chevron-down' });

// Interdits
// @ts-expect-error second picto sur une icône seule
Button({ label: 'a', icon: 'plus', iconOnly: true, suffixIcon: 'chevron-down' });
// @ts-expect-error second picto qui n'existe pas
Button({ label: 'a', suffixIcon: 'fleche' });
// @ts-expect-error « Activé » sur plein
Button({ label: 'a', variant: 'plein', pressed: true });
// @ts-expect-error « Activé » sur image
Button({ label: 'a', variant: 'image', pressed: false });
// @ts-expect-error icône seule sans icône
Button({ label: 'a', iconOnly: true });
// @ts-expect-error « icône après » sans icône
Button({ label: 'a', iconEnd: true });
// @ts-expect-error « icône après » avec icône seule
Button({ label: 'a', icon: 'plus', iconOnly: true, iconEnd: true });
// @ts-expect-error nouvel onglet sans adresse
Button({ label: 'a', newTab: true });
// @ts-expect-error « Activé » sur un lien
Button({ label: 'a', href: '/x', pressed: true });
// @ts-expect-error « Chargement » sur un lien
Button({ label: 'a', href: '/x', loading: true });
// @ts-expect-error xl avec du texte
Button({ label: 'a', size: 'xl' });
// @ts-expect-error dessin collé au lieu d'un nom
Button({ label: 'a', icon: '<svg/>' });
// @ts-expect-error « Activé » sur or
Button({ label: 'a', variant: 'or', pressed: true });
// @ts-expect-error « Activé » sur verre
Button({ label: 'a', variant: 'verre', pressed: true });
// @ts-expect-error taille d'icône sans icône
Button({ label: 'a', iconSize: 'md' });
// @ts-expect-error compact sans icône : rien à afficher sur téléphone
Button({ label: 'a', compact: true });
// @ts-expect-error compact n'existe qu'en md
Button({ label: 'a', icon: 'reel', size: 'lg', compact: true });
// @ts-expect-error actif plein hors contour
Button({ label: 'a', variant: 'discret', pressed: true, pressedStyle: 'plein' });
