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
| `affiche` | adresse de l'image, pour le survol | image de secours |

Passer les textes bruts. Charger `tokens.css`, `listRow.css`, puis `listRow.js`.

## Au survol

La ligne ne montre pas d'image elle-même : elle donne son adresse, et la page fait glisser **une seule affiche** d'une ligne à l'autre (`src/app/survol-affiche.js`), dans la colonne du milieu. Sur un écran tactile, rien. La page des composants ne montre donc pas l'affiche.

## Au clavier

Toute la ligne est un bouton.

## Écarts avec le site

- Titre en 600, le site est en 700.

## Bloqué par les types (`npm run types`)

- Titre, `onclick` ou heures manquants ; liste d'heures vide.
- Une couleur, un `class` ou un `style`.

## Exemples

```js
ListRow({ titre: 'Titre', horaires: ['14:00', '18:00'], onclick: "openFilm('Titre')" })
```
