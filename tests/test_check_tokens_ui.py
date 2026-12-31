"""Le contrôle des composants refuse ce qu'il doit refuser et laisse passer le reste."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "design"))
from check_tokens import depassements, lint_composant, lint_script, lint_site, lint_tout  # noqa: E402

TOKENS = {"--size-sm", "--size-md", "--gold", "--fs-sm", "--font-body"}


def refus(css, nom="button.css"):
    return lint_composant(nom, css, TOKENS)


class Refus(unittest.TestCase):
    def test_valeurs_en_dur(self):
        for decl in ("color:#fff", "background:rgba(0,0,0,.5)", "color:white", "height:40px", "padding:0 12px",
                     "margin-top:-4px", "top:21px", "width:2rem", "font-size:14px", "font-weight:600",
                     "font-weight:bold", "font-family:'DM Sans'", "line-height:1.7", "letter-spacing:.1em",
                     "opacity:.45", "border-radius:8px", "gap:calc(var(--size-sm) + 3px)"):
            with self.subTest(decl=decl):
                self.assertTrue(refus(f".a{{{decl};}}"))

    def test_sans_point_virgule_dans_une_media_et_sur_plusieurs_lignes(self):
        self.assertTrue(refus(".a:hover{height:40px}"))
        self.assertEqual(refus("@media(max-width:820px){\n  .a{\n    height:40px;\n  }\n}")[0][0], 3)

    def test_variable_inconnue_ou_locale_non_approuvee(self):
        self.assertTrue(refus(".a{height:var(--size-zz);}"))
        self.assertTrue(refus(".a{--ma-hauteur:40px;}"))
        self.assertTrue(refus(".a{--menu-numero:28px;}", "button.css"))

    def test_seuil_inconnu(self):
        self.assertTrue(refus("@media(max-width:700px){.a{gap:0;}}"))

    def test_commentaire_ne_desactive_rien(self):
        self.assertTrue(refus(".a{height:40px; /* check-tokens-ignore */}"))

    def test_javascript(self):
        self.assertTrue(lint_script("const c = '#ff0000';"))
        self.assertTrue(lint_script('return `<i style="width:40px">`;'))


class Tolerances(unittest.TestCase):
    def test_ce_qui_passe(self):
        css = (".a{height:var(--size-md);margin:0 auto;width:100%;top:50%;line-height:1;opacity:0;"
               "width:1px;margin:calc(-1 * var(--size-sm)) 0 0;border:2px solid var(--gold);"
               "box-shadow:0 6px 24px var(--gold);transition:opacity .18s;transform:translateY(6px);"
               "font-family:var(--font-body);color:currentColor;}\n"
               "@media(max-width:820px){.a{padding:var(--size-sm);}}")
        self.assertEqual(refus(css), [])

    def test_locale_approuvee(self):
        self.assertEqual(refus(".a{--menu-numero:28px;min-width:var(--menu-numero);}", "menu.css"), [])


class Site(unittest.TestCase):
    """Hors bibliothèque : le code neuf est refusé, où qu'il soit écrit."""

    def test_fautes_refusees(self):
        for nom, source in (
                ("src/app/app.js", 'const x = `<div style="color:#ff0000">`;'),
                ("src/app/app.js", 'const x = `<div style="padding:13px;font-size:13px">`;'),
                ("src/app/app.js", "el.style.color = '#ff0000';"),
                ("src/app/app.js", "el.style.marginTop = '13px';"),
                ("src/app/app.js", 'const x = `<button class="a">Voir</button>`;'),
                ("src/app/app.js", "document.createElement('input');"),
                ("src/template.html", "<button>Voir</button>"),
                ("src/template.html", '<div style="padding:13px">x</div>'),
                ("page.html", "<style>\n.p{color:red}\n</style>"),
                ("page.html", "<select></select>"),
                ("page.css", ".p{height:37px;}")):
            with self.subTest(source=source):
                self.assertTrue(lint_site(nom, source))

    def test_code_correct_accepte(self):
        for nom, source in (
                ("src/app/app.js", 'x.innerHTML = Button({ label: "Voir", onclick: "go()" });'),
                ("src/app/app.js", 'const x = `<div style="width:${w}px">&#039;</div>`;'),
                ("src/app/app.js", "el.style.transform = 'translateY(4px)'; location.hash = '#/seances';"),
                ("page.css", ".p{color:var(--text);padding:var(--size-sm);}")):
            with self.subTest(source=source):
                self.assertEqual(lint_site(nom, source), [])

    def test_l_existant_est_tolere_mais_pas_un_de_plus(self):
        une = {"a.js": [(1, "m")]}
        self.assertEqual(depassements(une, {"a.js": {"m": 1}}), [])
        self.assertEqual(len(depassements({"a.js": [(1, "m"), (9, "m")]}, {"a.js": {"m": 1}})), 1)
        self.assertEqual(len(depassements(une, {})), 1)

    def test_le_depot_passe(self):
        self.assertEqual(lint_tout(), [])


if __name__ == "__main__":
    unittest.main()
