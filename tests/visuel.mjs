// Comparaison visuelle : le site d'ici face à celui d'une référence git, écran par écran, pixel par pixel.
//   npm run visuel                → face à origin/main
//   REF=HEAD npm run visuel       → face au dernier commit
//   SEUL=fiche npm run visuel     → les seuls écrans dont le nom commence ainsi
// Mêmes données et même date que les parcours. S'il y a des différences, ouvrir tests/visuel/index.html.
import { execFileSync } from 'node:child_process';
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { FAUSSE_BASE } from './parcours/base.mjs';
import { FICHE_PAGES } from './parcours/fiche.mjs';
import { ouvrirNavigateur, pause } from './parcours/navigateur.mjs';

const REF = process.env.REF || 'origin/main';
const DOSSIER = fileURLToPath(new URL('./visuel/', import.meta.url));
const reference = execFileSync('git', ['show', `${REF}:index.html`], { encoding: 'utf8', maxBuffer: 20e6 });

const FILM = 'Film des deux jours';
const fiche = async n => { await n.cliquer(FILM, '.main'); await pause(900); };
const ECRANS = [
  ['accueil', async () => {}],
  ['liste', async n => n.cliquer('Liste', '#navShell')],
  ['liste-survol', async n => { await n.cliquer('Liste', '#navShell'); await pause(600); await n.survoler('Film du jour seulement', '.main'); await pause(600); }],
  ['liste-filtree', async n => { await n.cliquer('Liste', '#navShell'); await pause(600); await n.lire(`setCinema('Le Comoedia')`); }],
  ['semaine', async n => { await n.cliquer('Liste', '#navShell'); await n.cliquer('7J', '#navShell'); }],
  ['fiche', fiche],
  ['coulisses', async n => { await fiche(n); await n.cliquer('Coulisses', '#sidePanel'); }],
  ['evenements', async n => n.cliquer('Évènements', '#navShell')],
  ['evenements-survol', async n => { await n.cliquer('Évènements', '#navShell'); await pause(900); await n.survoler('Rencontre de décembre', '#evList'); await pause(600); }],
  ['cinema-sans-seance', async n => n.lire(`setCinema('Le Zola')`)],
  ['jour-sans-seance', async n => { await n.lire(`navDay(1)`); await pause(600); await n.lire(`setCinema('Le Zola')`); }],
  ['semaine-jour-vide', async n => { await n.cliquer('Liste', '#navShell'); await n.cliquer('7J', '#navShell'); await pause(600); await n.lire('scrollTo(0, document.body.scrollHeight)'); }],
];
// La barre : ses listes ouvertes, sa forme réduite, ses choix actifs.
const defiler = async n => { await n.lire('scrollTo(0, 300)'); await pause(900); };
const BARRE_ORDINATEUR = [
  ['barre-jours', async n => n.cliquer('AUJ 31', '#navShell')],
  ['barre-jour-suivant', async n => n.cliquer('Jour suivant', '#navShell')],
  ['barre-reduite', defiler],
  ['barre-mois', async n => { await n.cliquer('Évènements', '#navShell'); await pause(600); await n.cliquer('DÉCEMBRE', '#navShell'); }],
  ['barre-cine-choisi', async n => n.cliquer('Le Comoedia', '#navShell')],
];
const BARRE_TELEPHONE = [
  ['barre-menu-cines', async n => n.cliquer('Les cinés', '#navShell')],
  ['barre-menu-plus', async n => n.cliquer('Menu', '#navShell')],
  ['barre-jours', async n => n.cliquer('AUJ 31', '#navShell')],
  ['barre-reduite', defiler],
];
// Les cartes avec des liens de réservation, au repos, au survol et au clavier.
const RESA = 'Réserver 18:00 à Comédia — Film réservable';
const RESERVATIONS = [
  ['resa', async () => {}],
  ['resa-survol', async n => { await n.survoler(RESA, '.main'); await pause(600); }],
  ['resa-carte-survol', async n => { await n.survoler('Film réservable', '.main'); await pause(600); }],
  ['resa-cinema-seul', async n => n.lire(`setCinema('Le Comoedia')`)],
  // les cartes sur 7 jours ne s'atteignent que par l'adresse : « Détaillée » revient à un jour
  ['resa-semaine', async n => n.lire(`applyState('#/seances?periode=7j')`)],
];
// La fiche bien remplie : évènement, prix, long palmarès, puis la consigne de réservation.
const coulisses = async n => { await fiche(n); await n.cliquer('Coulisses', '#sidePanel'); await pause(600); };
const auBas = n => n.lire(`(() => { for (const e of document.querySelectorAll('.detail-wrap, .d-body')) e.scrollTop = e.scrollHeight; })()`);
const FICHES = [
  ['fiche-riche', fiche],
  ['fiche-evenement-deplie', async n => { await fiche(n); await n.cliquer('Rencontre', '#sidePanel'); }],
  ['fiche-equipe', coulisses],
  ['fiche-prix-ouverts', async n => { await coulisses(n); await n.cliquer('2 récompenses', '#sidePanel'); await pause(900); }],
  ['fiche-palmares', async n => { await coulisses(n); await auBas(n); }],
  ['fiche-d-un-evenement', async n => { await n.cliquer('Évènements', '#navShell'); await pause(900); await n.cliquer('Rencontre de décembre', '#evList'); await pause(900); }],
];
const FICHES_RESA = [
  ['fiche-resa', async n => { await n.cliquer('Film réservable', '.main'); await pause(900); }],
  ['fiche-resa-survol', async n => { await n.cliquer('Film réservable', '.main'); await pause(900); await n.survoler('Réserver 18:00 · Comédia', '#sidePanel'); await pause(600); }],
];
// Les écrans qui demandent une autre date ou des données qui n'arrivent pas.
const CAS = [
  [{}, ECRANS],
  [{ avant: FAUSSE_BASE }, RESERVATIONS],
  [{ pages: FICHE_PAGES }, FICHES],
  [{ avant: FAUSSE_BASE }, FICHES_RESA],
  [{ jour: 30 }, [['aujourdhui-vide', async () => {}]]],
  [{}, BARRE_ORDINATEUR, [[1280, 500]]],
  [{}, BARRE_TELEPHONE, [[375, 812]]],
  [{ muets: ['programme.json'] }, [['chargement', async n => n.lire('document.getAnimations().forEach(a => { a.pause(); a.currentTime = 0; })'), { charge: false }]]],
];

rmSync(DOSSIER, { recursive: true, force: true });
mkdirSync(DOSSIER, { recursive: true });
const differents = [];
let total = 0;
for (const [options, ecrans, tailles = [[1280, 900], [375, 812]]] of CAS) {
  const n = await ouvrirNavigateur({ ...options, pages: { ...options.pages, 'reference.html': reference } });
  try {
    for (const [largeur, hauteur] of tailles) for (const [nom, aller, chargement] of ecrans) {
      if (!nom.startsWith(process.env.SEUL || '')) continue;
      let photos = [], pareil = false;
      // Une animation peut être prise à mi-course : un écart n'est retenu que s'il revient.
      for (let essai = 0; essai < 2 && !pareil; essai++) {
        photos = [];
        for (const page of ['reference.html', 'index.html']) {
          await n.aller(page, { largeur, hauteur, ...chargement });
          await pause(800);
          await aller(n);
          await pause(1800);
          photos.push(await n.photo());
        }
        pareil = photos[0].equals(photos[1]);
      }
      total++;
      const titre = `${nom}-${largeur}`;
      console.log(`${pareil ? '✓' : '✗'} ${titre}`);
      if (pareil) continue;
      differents.push(titre);
      writeFileSync(`${DOSSIER}${titre}-avant.png`, photos[0]);
      writeFileSync(`${DOSSIER}${titre}-apres.png`, photos[1]);
    }
  } finally { await n.fermer(); }
}

if (differents.length) writeFileSync(`${DOSSIER}index.html`, `<!doctype html><meta charset="utf-8"><title>Comparaison visuelle</title>
<style>body{background:#777;font-family:sans-serif}img{width:49%;vertical-align:top}</style>
${differents.map(t => `<h2>${t} : avant (${REF}) | après</h2><img src="${t}-avant.png"> <img src="${t}-apres.png">`).join('\n')}`);
console.log(differents.length ? `\n${differents.length} écran(s) différent(s) sur ${total} : tests/visuel/index.html` : `\nLes ${total} écrans sont identiques à ${REF}.`);
process.exit(differents.length ? 1 : 0);
