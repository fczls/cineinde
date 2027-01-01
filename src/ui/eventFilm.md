# EventFilm

Un film au programme d'un évènement : affiche, titre, dates et état de la séance.

## Quand m'appeler ?

- Dans la **page d'un évènement**, pour chacun de ses films.

## Quand ne surtout pas m'appeler ?

- Pour la **liste des évènements** du mois.
- Pour une **carte de film** dans le programme des séances.
- Pour un bloc avec un **« + » sans destination**.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Un évènement sur une ligne | `EventRow` | disponible |
| Un film du programme | `FilmCard` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `titre` | texte, obligatoire | |
| `affiche` | adresse de l'image | pas d'affiche, texte pleine largeur |
| `dates` | texte | rien |
| `etat` | texte | rien |
| `onclick` | action | bloc informatif, sans « + » |
| `onErreur` | action si l'affiche ne charge pas | aucune |

Charger `tokens.css`, `eventFilm.css`, puis `icon.js`, `eventFilm.js`.

## Au clavier

Avec `onclick`, le bloc est un vrai bouton : Tab l'atteint, Entrée ou Espace l'ouvre. Sans, il n'est pas atteignable.

## Variables locales

Approuvée pour ce composant et inscrite dans le lint : `--affiche-largeur`.

## Écarts avec le site

- Espaces au-dessus des dates et de l'état : 4 et 8 px au lieu de 6 et 10.
- Interligne du titre : 1,5 au lieu de 1,25.

## Bloqué par les types (`npm run types`)

- Un bloc sans titre.

## Exemples

```js
EventFilm({ titre: 'Billy Elliot', affiche: url, dates: 'Le 12 janvier', etat: 'Séance au programme', onclick: "openFilm('Billy Elliot')" })
EventFilm({ titre: 'Film à annoncer', etat: 'Séance passée' })
```
