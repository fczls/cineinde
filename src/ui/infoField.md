# InfoField

Une information de la fiche d'un film, sous trois formes.

## Quand m'appeler ?

| Variante | Quand | Aujourd'hui sur |
|---|---|---|
| `champ` | un intitulé et une valeur courte | Réalisation, Année, Durée, Avec |
| `personne` | un membre de l'équipe | onglet Coulisses, « Équipe » |
| `prix` | les résultats d'une cérémonie | onglet Coulisses, « Palmarès » |

## Quand ne surtout pas m'appeler ?

- Pour le **titre** d'une section.
- Pour une **étiquette** sans intitulé, comme un genre.
- Pour le **synopsis** ou un texte long.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Titre de section | `SectionLabel` | disponible |
| Étiquette | `Tag` | disponible |
| Consigne | `Hint` | disponible |

## Réglages

Chaque variante a les siens ; en mélanger est refusé par les types.

| Réglage | Variante | Valeurs |
|---|---|---|
| `label` | champ, personne (obligatoire), prix (option) | intitulé, rôle ou cérémonie |
| `valeur` | champ, personne | texte, obligatoire |
| `films` | personne | liste de titres |
| `prix` | personne | `{ resume, oeuvres }` : au clic, le détail prend la place des films |
| `prix.oeuvres` | personne | `{ oeuvre, total, type, lignes }`, `type` : `recompense` ou `nomination` |
| `lignes` | prix | `{ categorie, resultat, gagne }`, obligatoire |

Passer les textes bruts. Charger `tokens.css`, `infoField.css`, puis `infoField.js`.

## Écarts avec le site

- L'intitulé fait 12 px partout ; sur le site, 10 px pour une personne.
- Le plus et le moins font 12 px au lieu de 10.
- « Voir les N lignes » reste un `Button` posé à côté, pas une partie du composant.

## Au clavier

Le bouton des prix s'actionne avec Entrée ou Espace ; son état ouvert est annoncé.

## Mouvement

Les films s'effacent, le détail apparaît et ce qui suit glisse à sa place, comme sur le site. Sans mouvement si le système le demande.

## Exemples

```js
InfoField({ label: 'Année', valeur: '2026' })
InfoField({ variant: 'personne', label: 'Montage', valeur: 'Vincent Tricon', films: ['Divines (2016)'] })
InfoField({ variant: 'prix', label: 'César', lignes: [{ categorie: 'Meilleur film', resultat: 'Lauréat', gagne: true }] })
```
