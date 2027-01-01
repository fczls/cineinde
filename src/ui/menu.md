# Menu

Une liste de choix qui s'ouvre sous un bouton.

## Quand m'appeler ?

- Pour **choisir une valeur dans une liste** : une date, un mois, un cinéma, un genre.
- Pour **ranger des actions secondaires** : le menu ☰.

## Quand ne surtout pas m'appeler ?

- Pour **deux ou trois choix** qui doivent rester visibles.
- Pour **une seule action principale**.
- Pour une **liste vide**.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Choix visibles en permanence | `SegmentedControl` | disponible |
| Une action seule | `Button` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `id` | texte unique dans la page, obligatoire | |
| `bouton` | `{ label, variant, icon, iconEnd, iconOnly, compact }` (`compact` : texte sur grand écran, icône seule sur téléphone) | `contour` |
| `elements` | au moins un `{ label, onclick, numero }` | |
| `choisi` | position du choix actuel, à partir de 0 | aucun |
| `chevron` | `true` : chevron après le texte, retourné quand la liste est ouverte, masqué quand le bouton est en icône seule | `false` |

Avec un bouton `compact`, la classe `is-replie` posée sur un parent force l'icône seule (barre réduite au défilement).

Passer les textes bruts. Charger `tokens.css`, `button.css`, `menu.css`, puis `icon.js`, `button.js`, `menu.js`.
Pour changer le libellé ou le choix, redessiner le `Menu`.

## Au clavier

Entrée ou Espace ouvre, Tab passe d'une ligne à l'autre, Échap ferme et revient au bouton. Un clic à côté ferme.

## Bloqué par les types (`npm run types`)

- Un menu sans bouton ou sans aucun élément.
- Un élément sans texte ou sans action.
- Deux choix actuels (`choisi` est une seule position).
- Un bouton écrit à la main, une couleur, un `class` ou un `style`.

## Exemples

```js
Menu({ id: 'jours', bouton: { label: 'AUJ 31', variant: 'or', icon: 'calendar', iconEnd: true },
  elements: [{ label: "Aujourd'hui", numero: 31, onclick: "pickDay('2026-12-31')" }], choisi: 0 })
```
