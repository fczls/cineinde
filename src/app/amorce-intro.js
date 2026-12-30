(function () {
  var el = document.getElementById('introEcran');
  var p = new URLSearchParams(location.search);
  var force = p.get('intro') === '1';
  var vue = false;
  try { vue = sessionStorage.getItem('intro-vue') === '1'; } catch (_) {}
  // Quatre raisons de ne pas jouer, toutes légitimes :
  // — l'écran a déjà été vu dans cette session : il annonce la semaine une fois,
  //   pas à chaque retour sur l'onglet ;
  // — l'arrivée se fait par lien profond : on vient chercher une chose précise,
  //   pas se faire présenter le programme. ⚠️ `#/seances` nu ne compte PAS :
  //   c'est l'état par défaut que le site s'écrit à lui-même au boot, et une URL
  //   copiée le porte presque toujours. Seuls un onglet autre, un filtre ou une
  //   fiche ouverte (donc une query) marquent une vraie intention ;
  // — mouvement réduit demandé — toute la séquence EST du mouvement, et la
  //   dégrader en écran fixe reviendrait à faire patienter devant une image ;
  // — `?intro=0`, pour la mise au point.
  var cible = location.hash !== '' && location.hash !== '#/seances';
  var refus = vue || cible
           || matchMedia('(prefers-reduced-motion: reduce)').matches
           || p.get('intro') === '0';
  if (refus && !force) { el.remove(); return; }
  try { sessionStorage.setItem('intro-vue', '1'); } catch (_) {}
  document.documentElement.classList.add('intro-on');
  window.__introArme = true;
})();
