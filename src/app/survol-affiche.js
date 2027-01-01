// ── Affiche au survol : vue Liste des séances et liste des évènements ──
(function() {
  const tooltip = document.getElementById('compactPosterTooltip');
  const layerA  = document.getElementById('compactPosterA');
  const layerB  = document.getElementById('compactPosterB');
  const imgA    = layerA.querySelector('img');
  const imgB    = layerB.querySelector('img');
  const FALLBACK = typeof POSTER_FALLBACK !== 'undefined' ? POSTER_FALLBACK : '';
  let hideTimer = null;
  let activeLayer = 'A';
  let lastSrc = '';
  let lastRowY = null;

  const ROWS = '.ui-row, .ui-evrow';
  // Au doigt, le « survol » simulé resterait collé après l'ouverture du détail.
  const peutSurvoler = window.matchMedia('(hover: hover)');

  function show(row, poster) {
    clearTimeout(hideTimer);
    tooltip.classList.remove('au-clic');
    const src = poster || FALLBACK;

    // Position: align with the poster slot (middle column)
    const slot = row.querySelector('.ui-row-place');
    const rect = slot ? slot.getBoundingClientRect() : row.getBoundingClientRect();
    const TW = 193, TH = 289;
    // Ligne d'évènement : pas de colonne réservée, et le titre est à gauche —
    // l'affiche se pose sur le filet, côté droit.
    let x = slot ? rect.left + (rect.width - TW) / 2 - 100 : rect.right - TW - 72;
    let y = rect.top + rect.height / 2 - TH / 2;
    x = Math.max(8, Math.min(window.innerWidth - TW - 8, x));
    y = Math.max(8, Math.min(window.innerHeight - TH - 8, y));

    tooltip.style.left = x + 'px';
    tooltip.style.top  = y + 'px';
    tooltip.classList.add('visible');

    // Crossfade when switching posters
    const rowCenterY = rect.top + rect.height / 2;
    if (src && src !== lastSrc) {
      lastSrc = src;
      const outLayer = activeLayer === 'A' ? layerA : layerB;
      const inLayer  = activeLayer === 'A' ? layerB : layerA;
      const inImg    = activeLayer === 'A' ? imgB : imgA;
      outLayer.classList.remove('active','from-top','from-bottom');
      inLayer.classList.remove('from-top','from-bottom');
      if (lastRowY !== null) {
        inLayer.classList.add(rowCenterY > lastRowY ? 'from-top' : 'from-bottom');
      }
      lastRowY = rowCenterY;
      inImg.src = src;
      inImg.onerror = () => { inImg.src = FALLBACK; };
      inLayer.classList.add('active');
      activeLayer = activeLayer === 'A' ? 'B' : 'A';
    } else if (lastRowY === null) {
      lastRowY = rowCenterY;
    }
  }

  function hide() {
    hideTimer = setTimeout(() => {
      tooltip.classList.remove('visible');
      lastRowY = null;
    }, 60);
  }

  document.addEventListener('mouseover', function(e) {
    const row = e.target.closest(ROWS);
    if (row && peutSurvoler.matches) show(row, row.dataset.poster);
  });
  document.addEventListener('mouseout', function(e) {
    if (e.target.closest(ROWS)) hide();
  });
  // Le clic ouvre le détail et masque la liste sous le curseur : aucun
  // `mouseout` n'est garanti, on retire l'affiche nous-mêmes.
  document.addEventListener('click', function(e) {
    if (/** @type {Element} */ (e.target).closest('.ui-evrow')) hide();
    // Liste des séances : la liste disparaît aussitôt, l'affiche ne doit pas traîner seule.
    if (/** @type {Element} */ (e.target).closest('.ui-row')) {
      clearTimeout(hideTimer);
      tooltip.classList.add('au-clic');
      tooltip.classList.remove('visible');
      lastRowY = null;
    }
  });
})();
