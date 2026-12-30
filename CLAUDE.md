# CLAUDE.md — instructions pour l'agent

CinéInde : agrégateur de programmes des cinémas indépendants de Lyon. Avant de travailler,
lire `README.md` (vue d'ensemble), `ARCHITECTURE.md` → `docs/architecture/` (invariants I1–I8,
contrats C1–C6) et `CHANGELOG.md` (chronologie).

## Frontend : `index.html` est GÉNÉRÉ — ne jamais l'éditer à la main

`index.html` est assemblé par `build_ui.py`. Toute édition directe est écrasée au prochain build.

Chaîne de build :

```
src/ui/tokens.json ──build_tokens.py──▶ src/ui/tokens.css ─┐
src/components.css ─────────────────────────────────────┤──build_ui.py──▶ index.html
src/app/*.js ───────────────────────────────────────────┤   (+ design.html : galerie)
src/template.html  ─────────────────────────────────────┘
```

- **Couleur / taille de police / rayon / spacing** → éditer `src/ui/tokens.json`, puis `python3 build_ui.py`.
- **Style d'un composant** → `src/components.css`.
- **Markup** → `src/template.html`. **JavaScript** → `src/app/*.js` (réinséré au build à la place des marqueurs `@@JS:…`).
- Après toute modif de `src/` ou `src/ui/tokens.json` : **`python3 build_ui.py`**, puis commit `index.html` avec les sources.

Bibliothèque de composants : `src/ui/` (aperçu : `composants.html`). Après une modification de JavaScript :
`npm run types` (`npm ci` une fois par clone). Ne pas réenregistrer la référence des erreurs (`--ref`) sans accord.

Fichiers générés à ne pas éditer : `index.html`, `src/ui/tokens.css`, le bloc `:root` (marqueurs `@tokens`).

`fiches.json` (onglet Coulisses des fiches) est aussi généré, par `scripts/essai_fiches.py` à chaque run du scraper : ne pas l'éditer à la main.

### Avant de pousser : le changelog des tokens

**Si un commit de la série à pousser touche `src/ui/tokens.json`**, alors avant `git push` :

```
python3 design/build_tokens_changelog.py && python3 build_ui.py
```

puis committer `design/tokens-changelog.json` + `design.html` (message : `chore: changelog des tokens`).

L'entrée du changelog porte le sha et le sujet du commit : elle **ne peut être générée qu'une fois ce
commit écrit**, d'où un commit de suivi plutôt qu'une étape de build. Le script reconstruit tout
l'historique à chaque passage — un oubli se rattrape intégralement au passage suivant, rien ne se perd.
Aucune action si le commit ne touche pas `tokens.json`. Détail : § Galerie.

Un hook `pre-push` (`.githooks/pre-push`) refuse le push si le changelog est en retard — c'est le seul
garde-fou possible, la CI ne pouvant pas le vérifier (checkout superficiel). **`core.hooksPath` est une
config locale, à poser une fois par clone :**

```
git config core.hooksPath .githooks
```

Le hook s'efface de lui-même là où il ne peut pas juger : clone superficiel, `python3` absent, push de
pure suppression. Contournement ponctuel : `git push --no-verify`.

## Design system : jamais de valeur brute

Lire `design/DSDS.md` avant d'écrire du CSS. Dans `src/components.css` :

- **Couleurs, tailles de police, rayons** → toujours `var(--…)`, jamais `#hex` / `rgba()` / `Npx`.
  Nouveau besoin → ajouter le token à `src/ui/tokens.json`, pas une valeur en dur.
- **Espacements** (`padding`/`margin`/`gap`) → grille 2px, valeurs paires (littéral px toléré, pas de var).
- Exceptions couleur (one-offs) : allowlist dans `design/check_tokens.py` + `docs/design-system/color-mapping.md`.

Le lint `python3 design/check_tokens.py` fait foi. Un hook `PostToolUse` (`.claude/settings.json`)
le lance après chaque édition et renvoie les violations — les corriger avant de continuer.

## Galerie

`design.html` = référence vivante des tokens (valeurs + notes d'usage), régénérée par `build_ui.py`.
Voir via `python3 tools/serve.py` → `http://localhost:4173/design.html`.

Quatre vues, via la bascule en haut de page : **Styles** (l'échelle actuelle, en visuel), **Tokens**
(`#tokens`, la liste à plat), **Composants** (`#composants`, `composants.html` affiché dans la page) et **Changelog**
(`#changelog` — l'historique des tokens : ajouts, valeurs et notes d'usage modifiées, suppressions).

Le changelog vient de `design/tokens-changelog.json`, **dérivé de l'historique git** de
`src/ui/tokens.json` — la CI fait un checkout superficiel, d'où un fichier committé plutôt qu'un
calcul à la volée. Le script refuse d'ailleurs de tourner sur un clone superficiel, qui produirait
un historique tronqué. Procédure de mise à jour : § « Avant de pousser » ci-dessus.

## Pipeline de données (rappel)

`scraper.py` (Comoedia : site, PDF en secours ; + Lumière) → Supabase (source) + `programme.json` (fallback). Ne jamais
committer de clé : secrets via GitHub Actions. Détails : `docs/architecture/`.

## Fin d'échange

Après une modification du code ou des données (une simple question ne déclenche rien) :

1. **Documentation** : `CHANGELOG.md`, `README.md` si l'usage change, et `docs/architecture/` si un invariant
   ou un contrat change.
2. **Données** : si le scraper ou la base ont changé, `python3 tools/controle_fiches.py` (lecture seule ;
   doublons, fiches vides, réalisateurs discordants).
3. **Consignes** : si une instruction a manqué ou induit en erreur, proposer la modification de `CLAUDE.md`.

Signaler les écarts. Ne rien supprimer ni corriger en base sans accord.
