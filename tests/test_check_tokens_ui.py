"""Le contrôle des composants refuse ce qu'il doit refuser et laisse passer le reste."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "design"))
from check_tokens import lint_composant, lint_script  # noqa: E402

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


if __name__ == "__main__":
    unittest.main()
