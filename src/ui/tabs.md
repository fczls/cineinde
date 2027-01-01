# Tabs

Des onglets : ils changent le contenu affiché en dessous d'eux.

## Quand m'appeler ?

- Pour **ranger deux à quatre contenus au même endroit**, un seul visible : « Séances » et « Coulisses » dans la fiche d'un film.

## Quand ne surtout pas m'appeler ?

- Pour **régler un affichage** (Détaillée ou Liste, 1J ou 7J).
- Pour **filtrer une liste**.
- Pour **aller sur une autre page**.
- Quand il n'y a **qu'un seul contenu** : pas d'onglets.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Régler un affichage | `SegmentedControl` | disponible |
| Filtrer | `Button` avec `pressed` | disponible |
| Titre d'une section | `SectionLabel` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `label` | nom du groupe, lu par les lecteurs d'écran, obligatoire | |
| `onglets` | au moins deux `{ id, label, panneau, icon, iconLabel }` | |
| `choisi` | position de l'onglet actif, à partir de 0, obligatoire | |

Passer les textes bruts. Charger `tokens.css`, `tabs.css`, puis `icon.js`, `tabs.js`.
Chaque `panneau` porte `role="tabpanel"` ; ceux qui ne sont pas choisis portent `hidden` au départ.
Au clic, le composant montre le bon panneau et cache les autres.

## Défilement

La barre reste en haut. Si elle y est collée quand on change d'onglet, le nouveau contenu reprend à son début.

## Au clavier

Tab entre sur l'onglet actif ; les flèches gauche et droite changent d'onglet, Début et Fin vont au premier et au dernier.

## Écarts avec le site

- La barre fait 48 px de haut au lieu de 52 : marges prises dans l’échelle.
- La couronne de lauriers fait 18 px au lieu de 20.

## Bloqué par les types (`npm run types`)

- Moins de deux onglets, ou aucun onglet actif.
- Un onglet sans texte, sans `id` ou sans `panneau`.

## Exemples

```js
Tabs({ label: 'Rubriques de la fiche', choisi: 0, onglets: [
  { id: 'ongletSeances', label: 'Séances', panneau: 'seances' },
  { id: 'ongletCoulisses', label: 'Coulisses', panneau: 'coulisses', icon: 'laurel', iconLabel: 'Film récompensé' },
] })
```
