# Revue du design system, 31 décembre 2026

Revue faite avant tout remplacement sur le vrai site, sur le commit `3e0097b`.
Les essais ont été menés sur une copie jetable du dépôt ; rien n'a été modifié dans le code.

## Verdict

| Question | Réponse |
|---|---|
| La façon de faire est-elle optimale pour de futures pages ? | **Pas encore.** Les fondations sont saines, l'assemblage manque. |
| La migration se passera-t-elle sans rien casser ? | **Non garanti.** La première étape est sûre, les suivantes ne sont pas assez couvertes. |
| Les règles font-elles respecter le design system ? | **Non.** Elles protègent la bibliothèque, pas le site ni les nouvelles pages. |

## 1. Futures pages

**Ce qui tient**

- Une source unique pour les tokens, avec une page qui les documente.
- Dans `src/ui/` : lint strict, types stricts et combinaisons interdites testées.
- Aucune dépendance ajoutée au site, aucune collision de noms avec son JavaScript.

**Ce qui manque**

1. **Le site ne charge pas la bibliothèque.** `build_ui.py` n'inclut pas `src/ui/`. Une nouvelle fonctionnalité du site ne peut donc utiliser aucun composant aujourd'hui.
2. **Aucune liste unique des composants.** Chaque page doit charger les `.css` et `.js` un par un, dans le bon ordre. Ajouter un composant demande une dizaine de retouches manuelles dans `composants.html` et dans le chargeur des tests.
3. **Les clics sont des textes** (`onclick: 'openFilm(…)'`). Les types acceptent n'importe quel texte, et l'appelant doit échapper lui-même les titres qu'il y met.
4. **Pas de styles de texte.** Chaque composant recompose taille, graisse, interligne et espacement des lettres. C'est un avis, pas un défaut mesuré.
5. **Composants manquants** : `Tabs`, `Podium`, `EventBanner`, la page d'un évènement, l'éventail et la liste des évènements, la grille de la semaine, la fenêtre « À propos ».

## 2. Migration

**Vérifié : charger la bibliothèque dans le vrai site ne change rien.** Sur une copie, avec les 14 composants inclus : 8 parcours sur 8, et 0 élément différent (position, taille, couleurs, texte, marges) sur accueil, fiche, coulisses, liste et évènements, à 1280 et 375 px. La page passe de 289 à 369 Ko (non compressée).

**Ce qui n'est pas couvert**

- `src/components.css` contient 534 valeurs en px écrites en dur et aucun `var(--size-*)`.
- `template.html` et `app.js` contiennent 37 `<button>` écrits à la main.
- Les parcours ne testent ni les liens de réservation, ni le détail d'un évènement, ni le filtre par cinéma, ni les clics dans la grille 7 jours, ni « À propos », ni les liens directs, ni le clavier.
- Aucune comparaison visuelle automatique n'existe ; celle ci-dessus a été faite à la main.
- La copie d'essai (`apercu-composants.html`) n'utilise ni `Hint` ni `InfoField`.
- Voir aussi `AUDIT-COMPOSANTS.md`.

## 3. Règles

Essais : une faute ajoutée à la fois, puis `check_tokens.py`.

| Faute | Résultat |
|---|---|
| Couleur, px ou variable locale dans `src/ui/` | refusée |
| Couleur, taille de police ou rayon en dur dans `components.css` | refusée |
| Couleur ou px en dur dans `app.js` (`style="…"`, `el.style`) | **acceptée** |
| Couleur ou px en dur dans `template.html` | **acceptée** |
| `<button>` écrit à la main dans le site | **accepté** |
| Nouvelle page `.html` ou nouveau `.css` hors de ces dossiers | **accepté** |
| Animation de `width` | acceptée |

Autres trous :

- **La règle sur les éléments natifs, demandée au départ, n'a jamais été écrite.** C'est un oubli de ma part.
- **GitHub ne lance que le lint** : ni les types, ni les tests, ni les parcours.
- **`main` n'est pas protégée** : un contrôle en échec n'empêche pas de fusionner.
- **Le hook de l'agent ne voit que ses outils d'édition.** Une modification faite par un script en ligne de commande lui échappe (c'est ainsi que j'ai souvent travaillé ici). Le contrôle avant commit la rattrape, sur les clones où `core.hooksPath` est posé.
- **`DSDS.md` §3 décrit les anciennes classes** (`.film-card`, `.compact-row`), et un agent pourrait les imiter.
- **`docs/architecture/frontend.md` ne parle pas de `src/ui/`.**

## Suite donnée : les règles sont verrouillées

Après cette revue, le lint a été étendu à tout le site, avec l'existant toléré (647 écarts enregistrés), les
éléments natifs refusés, et les types, tests et parcours ajoutés au contrôle GitHub. Le tableau de la section 3
décrit l'état d'avant. Restent ouverts : la protection de `main` (à ne pas activer sans dérogation pour le robot de mise à jour), le hook limité aux outils d'édition,
`DSDS.md` §3 et `frontend.md`.

## Ordre conseillé

1. **Verrouiller les règles** : lint étendu au reste du site et aux nouveaux fichiers, avec l'existant enregistré comme référence (le principe déjà utilisé pour les types) ; éléments natifs refusés hors de `src/ui/` ; types, tests et parcours sur GitHub. Ne pas protéger `main` telle quelle : exiger les contrôles bloquerait le robot de mise à jour (`scraper.yml`), qui y écrit directement. À défaut, ne fusionner qu'avec la coche verte.
2. **Inclure la bibliothèque dans `build_ui.py`** depuis une liste unique, partagée avec la page des composants et les tests.
3. **Compléter les parcours** (réservation en premier) et automatiser la comparaison visuelle.
4. **Migrer écran par écran**, une pull request chacun : chargement et titres, puis étiquettes et états vides, liste, cartes, barre d'outils, fiche.
5. **Mettre à jour** `DSDS.md` et `frontend.md` au fil de la migration.
