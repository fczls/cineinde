# ListRow

Un film sur une ligne : son titre et ses heures.

## Quand m'appeler ?

- Pour la **vue liste** : beaucoup de films à parcourir d'un coup d'œil, groupés par cinéma.

## Quand ne surtout pas m'appeler ?

- Quand on doit **réserver depuis la liste** : les heures sont du texte.
- Pour un **évènement**.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Affiche et réservation | `FilmCard` | disponible |
| Un horaire cliquable | `Showtime` | disponible |
| Titre du cinéma au-dessus | `SectionLabel` (`cinema`) | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `titre` | texte, obligatoire | |
| `horaires` | au moins une heure, « 18:00 » | |
| `onclick` | ouvre la fiche, obligatoire | |
| `affiche` | adresse de l'image | image de secours |

Passer les textes bruts. Charger `tokens.css`, `listRow.css`, puis `listRow.js`.

## Au survol

Sur ordinateur, l'affiche apparaît au milieu de la ligne, penchée. Elle n'est téléchargée qu'à ce moment. Sur téléphone, rien, et aucune image n'est demandée.

## Au clavier

Toute la ligne est un bouton.

## Écarts avec le site

- Le site fait glisser une seule affiche d'une ligne à l'autre ; ici chaque ligne a la sienne.
- Titre en 600, le site est en 700.

## Bloqué par les types (`npm run types`)

- Titre, `onclick` ou heures manquants ; liste d'heures vide.
- Une couleur, un `class` ou un `style`.

## Exemples

```js
ListRow({ titre: 'Titre', horaires: ['14:00', '18:00'], onclick: "openFilm('Titre')" })
```
