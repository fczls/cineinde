// Vérification des types, en deux régimes :
//   - src/ui/ (bibliothèque) et tests/types/ (combinaisons interdites) : mode strict,
//     aucune erreur tolérée ;
//   - le reste : les erreurs antérieures à TypeScript sont enregistrées dans
//     tools/types-reference.json, seules les NOUVELLES font échouer.
// Usage : npm run types            (vérifie)
//         npm run types -- --ref   (réenregistre la référence — avec accord)
import { spawnSync } from 'node:child_process';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const racine = join(dirname(fileURLToPath(import.meta.url)), '..');
const reference = join(racine, 'tools', 'types-reference.json');
const tsc = join(dirname(createRequire(import.meta.url).resolve('typescript/package.json')), 'bin', 'tsc');

function erreurs(projet) {
  const r = spawnSync(process.execPath, [tsc, '-p', projet, '--pretty', 'false'],
    { cwd: racine, encoding: 'utf8' });
  const lignes = (r.stdout || '').split('\n').filter(l => /error TS\d+/.test(l));
  // Une sortie en échec sans erreur lisible = configuration cassée : on ne la tait pas.
  if (r.status !== 0 && !lignes.length) {
    console.error(r.stdout || r.stderr || r.error);
    process.exit(1);
  }
  return lignes;
}

// Sans numéro de ligne : déplacer du code ne crée pas d'erreur « nouvelle ».
const cle = l => l.replace(/\(\d+,\d+\)/, '');

const strictes = existsSync(join(racine, 'src', 'ui')) ? erreurs('tsconfig.ui.json')
  .filter(l => l.startsWith('src/ui/') || l.startsWith('tests/types/')) : [];
const autres = erreurs('tsconfig.json').filter(l => !l.startsWith('src/ui/'));

if (process.argv.includes('--ref')) {
  writeFileSync(reference, JSON.stringify(autres.map(cle).sort(), null, 1) + '\n');
  console.log(`Référence enregistrée : ${autres.length} erreurs antérieures.`);
  process.exit(0);
}

const reste = existsSync(reference) ? JSON.parse(readFileSync(reference, 'utf8')) : [];
const nouvelles = autres.filter(l => {
  const i = reste.indexOf(cle(l));
  if (i < 0) return true;
  reste.splice(i, 1);
  return false;
});

const toutes = [...strictes, ...nouvelles];
if (toutes.length) {
  console.error(`✗ types : ${toutes.length} erreur(s)\n` + toutes.map(l => '  ' + l).join('\n'));
  process.exit(1);
}
console.log(`✓ types : aucune erreur nouvelle (${autres.length} antérieures tolérées).`);
