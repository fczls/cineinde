# Button

Le bouton de la bibliothèque. Aperçu : [`composants.html`](../../composants.html).

## Quand m'appeler ?

- Pour **déclencher une action** : réserver, fermer, afficher plus, passer au mois suivant.
- Pour **activer ou désactiver** un filtre ou une vue (`pressed`, en `contour` ou `discret`).
- Pour un **lien qui est l'action mise en avant** d'un écran, comme « Bande-annonce » (`href`).

| Variante | Quand | Exemple |
|---|---|---|
| `plein` | l'action principale, une seule par écran | Réserver |
| `contour` | le choix par défaut | Voir plus |
| `discret` | l'action secondaire | Fermer |
| `image` | posé sur une affiche ou une photo, jamais sur le fond noir | Bande-annonce |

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
| Information non cliquable | `Tag` | pas encore dans la bibliothèque |
| Horaire de séance | `Showtime` | pas encore dans la bibliothèque |
| Choix dans une liste | `Menu` | pas encore dans la bibliothèque |
| Carte ou ligne cliquable | `FilmCard` ou `ListRow` | pas encore dans la bibliothèque |

Tant qu'un composant n'est pas dans la bibliothèque : garder ce qui existe sur le site, et **demander avant de créer** un composant ou une variante. Ne pas détourner `Button`.

## Bien le régler

- Une adresse (`href`) pour aller ailleurs, un clic (`onclick`) pour agir : jamais les deux.
- Libellé court et jamais vide : « Voir les séances », pas « Cliquez ici ».
- Icône seule uniquement si le symbole est évident (croix, flèche).
- Désactivé : rare, avec la raison visible à côté.
- `sm` (36 px) : éviter au tactile, 44 px sont recommandés.

## Bloqué par les types (`npm run types`)

- « Activé » (`pressed`) sur `plein` ou `image` : il efface la variante.
- « Activé » ou « Chargement » sur un lien (`href`).
- Icône seule sans icône ; « icône après » sans icône ou avec icône seule.
- « Nouvel onglet » sans adresse.
- `xl` autrement qu'en icône seule.
- Variante ou taille inconnue, libellé oublié, `class` ou `style`.

## Exemples

```js
Button({ label: 'Réserver', variant: 'plein', onclick: 'reserver()' })
Button({ label: 'Bande-annonce', variant: 'image', icon: PLAY, href: url, newTab: true })
Button({ label: 'Fermer', variant: 'discret', icon: CROIX, iconOnly: true })
```
