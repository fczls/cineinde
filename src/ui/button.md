# Button

Le bouton de la bibliothèque. Aperçu : [`composants.html`](../../composants.html).

## Quand m'appeler ?

- Pour **déclencher une action** : réserver, fermer, afficher plus, passer au mois suivant.
- Pour **activer ou désactiver** un filtre ou une vue (`pressed`, en `contour` ou `discret`).
- Pour un **lien qui est l'action mise en avant** d'un écran, comme « Bande-annonce » (`href`).

| Variante | Quand | Exemple |
|---|---|---|
| `plein` | l'action principale, une seule par écran | Voir demain |
| `contour` | le choix par défaut, bordure visible | flèches des évènements |
| `discret` | sans bordure : onglets, bascules, flèches de date | Séances / Évènements |
| `or` | la valeur choisie qui ouvre une liste | la date, le mois |
| `gris` | le grand bouton rond sous les évènements | le « + » |
| `verre` | posé sur une affiche, pour une action secondaire | fermer une fiche |
| `image` | posé sur une affiche, pour l'action principale | Bande-annonce |

## Reproduire les boutons du site

Écarts voulus, pour s'en tenir aux tokens : marge latérale en `xs` et sur image à 16 px (18 sur le site), écart libellé-icône du bouton doré à 8 px (10 sur le site). Le bouton doré a le même texte que les onglets voisins.

| Sur le site | Réglages |
|---|---|
| Onglets, bascule de vue | `variant: 'discret', pressed, icon, compact: true` |
| Filtre cinéma | `size: 'lg', pressed, pressedStyle: 'plein'` |
| Flèches des cinémas | `icon, iconOnly: true, opaque: true` |
| Flèches de date | `variant: 'discret', icon, iconOnly: true` |
| Bouton de date | `variant: 'or', icon: 'calendar', iconEnd: true` |
| Flèches des évènements | `variant: 'contour', icon, iconOnly: true, iconSize: 'md'` |
| « + » des évènements | `variant: 'gris', size: 'xl', icon: 'plus', iconOnly: true` |
| Voir demain | `variant: 'plein', size: 'xs', icon: 'clock'` |
| Fermer une fiche | `variant: 'verre', size: 'lg', icon: 'close', iconOnly: true` |
| Bande-annonce | `variant: 'image', icon: 'play', href, newTab: true` |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `label` | texte, obligatoire ; nom lu si `iconOnly` | |
| `variant` | voir le tableau des variantes | `contour` |
| `size` | `xs` 32, `md` 40, `lg` 48, `xl` 72 px | `md` |
| `icon` | un nom d'`Icon` | |
| `iconSize` | `sm` 16, `md` 18 px | `sm` |
| `iconOnly`, `iconEnd` | oui ou non | non |
| `pressed` | oui ou non (`contour`, `discret`) | |
| `pressedStyle` | `plein` : fond doré quand activé (`contour`) | contour doré |
| `compact` | oui : texte sur grand écran, icône seule sous 820 px (`md`, avec `icon`) | non |
| `suffixIcon` | nom d'`Icon` : second picto après le texte, masqué en icône seule | aucun |
| `opaque` | oui : fond opaque, quand un contenu défile dessous (`contour`) | non |
| `disabled`, `loading` | oui ou non | non |
| `href`, `newTab` | adresse, nouvel onglet | |
| `onclick`, `id` | texte | |
| `attrs` | attributs `data-…` et `aria-…` | |

## Installer

Charger dans cet ordre : `tokens.css`, `button.css`, puis `icon.js`, `button.js`.

## Changer un état après l'affichage

- **Onglet ou filtre :** changer `aria-pressed` (`bouton.setAttribute('aria-pressed', 'true')`), pas de classe `active`.
- **Masquer :** entourer le bouton d'un conteneur et masquer le conteneur. `class` est interdit sur `Button`.
- **Placer** (coin d'une affiche) : positionner le conteneur, jamais le bouton.
- **Libellé qui change :** redessiner le bouton dans son conteneur.

## Quand ne surtout pas m'appeler ?

- Pour un **lien dans une phrase** ou un pied de page.
- Pour une **information qui ne se clique pas** : nom de cinéma, type d'évènement, version VO ou VF.
- Pour un **horaire de séance**.
- Pour un **choix dans une liste déroulante**.
- Pour **toute une carte ou toute une ligne** cliquable.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Lien dans une phrase | un lien simple `<a>` | disponible |
| Information non cliquable | `Tag` | disponible |
| Horaire de séance | `Showtime` | disponible |
| Choix dans une liste | `Menu` | pas encore dans la bibliothèque |
| Carte ou ligne cliquable | `FilmCard` ou `ListRow` | pas encore dans la bibliothèque |

Tant qu'un composant n'est pas dans la bibliothèque : garder ce qui existe sur le site, et **demander avant de créer** un composant ou une variante. Ne pas détourner `Button`.

## Bien le régler

- Une adresse (`href`) pour aller ailleurs, un clic (`onclick`) pour agir : jamais les deux.
- Libellé court et jamais vide : « Voir les séances », pas « Cliquez ici ».
- Icône seule uniquement si le symbole est évident (croix, flèche).
- Désactivé : rare, avec la raison visible à côté.
- Hauteurs sur une grille de 8 pour `md` (40) et `lg` (48). `md` et en dessous sont sous les 44 px qu'Apple conseille au tactile.
- Sous 820 px, les boutons `md` à texte réduisent leur marge latérale à 12 px.

## Bloqué par les types (`npm run types`)

- « Activé » (`pressed`) ailleurs que sur `contour` et `discret`.
- `iconSize` sans icône, ou sur `xl`.
- « Activé » ou « Chargement » sur un lien (`href`).
- Icône seule sans icône ; « icône après » sans icône ou avec icône seule.
- « Nouvel onglet » sans adresse.
- `xl` autrement qu'en icône seule.
- Variante ou taille inconnue, libellé oublié, `class` ou `style`.

## Exemples

```js
Button({ label: 'Réserver', variant: 'plein', onclick: 'reserver()' })
Button({ label: 'Bande-annonce', variant: 'image', icon: 'play', href: url, newTab: true })
Button({ label: 'Fermer', variant: 'discret', icon: 'close', iconOnly: true })
```

## Repli et piste

- **`.is-replie`** posée sur un parent : les boutons `compact` qu'il contient passent en icône seule, comme sous 820 px. C'est la seule règle de repli : ne pas la recopier dans un autre composant.
- **`.ui-piste`** : le fond arrondi qui réunit des boutons (alignement, écart, marge, fond, rayon). La disposition (`display`) reste au composant qui la porte.
