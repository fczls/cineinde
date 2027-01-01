# FilmVisual

Le visuel de la fiche d'un film ou d'un évènement.

## Quand m'appeler ?

- `affiche` : l'**affiche en grand**, à côté de la fiche, sur ordinateur.
- `entete` : l'**image en tête de la fiche**, avec la croix et la bande-annonce.

## Quand ne surtout pas m'appeler ?

- Pour l'**affiche d'une carte** ou d'une ligne de liste.
- Pour une **illustration** d'écran vide.
- Pour une image **sans fiche autour**.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Film dans la liste | `FilmCard` | disponible |
| Film en une ligne | `ListRow` | disponible |
| Rien à afficher | `EmptyState` | disponible |

## Réglages

| Réglage | Variante | Valeurs | Défaut |
|---|---|---|---|
| `variant` | | `affiche`, `entete`, obligatoire | |
| `image` | les deux | adresse de l'image | image de secours ou fond uni |
| `flou` | entete | oui quand l'image n'est qu'une affiche | non |
| `onFermer` | entete | action de la croix, obligatoire | |
| `bandeAnnonce` | entete | adresse de la vidéo | pas de bouton |
| `onErreur` | entete | action si l'image ne charge pas | aucune |

Charger `tokens.css`, `button.css`, `filmVisual.css`, puis `icon.js`, `button.js`, `filmVisual.js`.
La page place le composant (colonnes, marges) et peut cacher `.ui-visuel-fermer` quand elle a sa propre croix.

## Mouvement

Deux animations du site s'y accrochent : l'affiche qui vole de la carte vers `.ui-visuel-img`, et sur
téléphone la réduction de l'en-tête en barre au défilement. Ne pas renommer les classes `ui-visuel-*`.

## Variables locales

Approuvées pour ce composant et inscrites dans le lint : `--visuel-hauteur`, `--visuel-hauteur-mobile`, `--visuel-hauteur-reduite`.

## Écarts avec le site

- Le voile de l'en-tête a la couleur du fond, noir pur, au lieu d'un noir grisé.
- Sans aucune image, le fond est le dégradé par défaut et non la teinte du film.

## Bloqué par les types (`npm run types`)

- Une variante inconnue.
- Un en-tête sans `onFermer` ; une bande-annonce sur l'affiche.

## Exemples

```js
FilmVisual({ variant: 'affiche', image: affiche })
FilmVisual({ variant: 'entete', image: fond, onFermer: 'closeDetail()', bandeAnnonce: url })
```
