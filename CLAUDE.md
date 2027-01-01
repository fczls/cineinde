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
src/ui/*.js, *.css  (liste : src/ui/composants.json) ───┤
src/template.html  ─────────────────────────────────────┘
```

- **Couleur / taille de police / rayon / dimension** → éditer `src/ui/tokens.json`, puis `python3 build_ui.py`.
- **Style d'un composant** → `src/components.css`.
- **Markup** → `src/template.html`. **JavaScript** → `src/app/*.js` (réinséré au build à la place des marqueurs `@@JS:…`).
- Après toute modif de `src/` ou `src/ui/tokens.json` : **`python3 build_ui.py`**, puis commit `index.html` avec les sources.

Bibliothèque de composants : `src/ui/` (aperçu : `composants.html`). Le site la charge ; tout nouveau composant
s'ajoute à `src/ui/composants.json`, que lisent le build, la page des composants et les tests. `npm run visuel`
compare l'affichage à `origin/main`. Après une modification de JavaScript :
`npm run types` (`npm ci` une fois par clone). Ne pas réenregistrer la référence des erreurs (`--ref`) sans accord.
Après toute modification de `src/ui/` : `node tests/button.test.mjs` (tests de tous les composants), que ni
`npm run types` ni `npm run parcours` ne lancent.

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

**Avant d'utiliser, créer ou modifier un composant ou un token, et avant d'écrire du CSS : relire
`design/DSDS.md`.** Les règles y sont ; ceci n'en est que le rappel.

- Chercher un composant existant dans `src/ui/` avant d'écrire de l'interface.
- Demander avant de créer un composant, une variante ou un token.
- Jamais de couleur, taille de police ou rayon en dur : `var(--…)`.
- Dans `src/ui/`, toute marge, tout écart et toute hauteur fixe passe par un token `var(--size-*)`.
- Demander avant de créer une variable locale dans `src/ui/`, ou d'ajouter une exception au lint.
- Ne jamais désactiver une règle, le lint ou un hook sans accord.
- Ni valeur brute ni élément natif (`<button>`, `<input>`, `<select>`, `<textarea>`) dans du code neuf, **où qu'il
  soit** : `template.html`, `src/app/`, `components.css`, nouvelle page. L'existant est compté dans
  `design/check_tokens_reference.json` ; ne pas le réenregistrer (`--ref`) sans accord.

Le lint `python3 design/check_tokens.py` fait foi. Un hook `PostToolUse` (`.claude/settings.json`)
le lance après chaque édition et renvoie les violations — les corriger avant de continuer. Il tourne aussi avant
chaque commit (`.githooks/pre-commit`, même `core.hooksPath` que plus haut) et sur chaque pull request
(`.github/workflows/controles.yml`, qui lance aussi les types, les tests et les parcours). Pas de `git commit --no-verify` sans accord.

## Pas de redondance

- Chercher avant d'écrire : une fonction, un style, un dessin ou une liste métier ne s'écrit qu'à un endroit.
- Après une modification de code : `python3 design/check_redondances.py`. Corriger ce qui est nouveau, ou dire
  pourquoi la répétition est voulue. Détail : `design/DSDS.md` §5. Pas de `--ref` sans accord.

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
