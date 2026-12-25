"""Contrôle en lecture seule des fiches (tools/controle_fiches.py)."""
import importlib.util
import unittest
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "controle", Path(__file__).resolve().parent.parent / "tools" / "controle_fiches.py")
C = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(C)


class TestControle(unittest.TestCase):
    def test_doublon_repere_volets_ignores(self):
        fiches = [{"titre": "Je vois des immeubles tomber comme la foudre"},
                  {"titre": "Je Vois des Immeubles Tomber Comme de la Foudre"},
                  {"titre": "Toy Story 4"}, {"titre": "Toy Story 5"}]
        self.assertEqual(len(C.doublons(fiches)), 1)

    def test_fiche_vide(self):
        fiches = [{"titre": "a", "poster": "x", "synopsis": "y"},
                  {"titre": "b", "poster": None, "synopsis": "y"}]
        self.assertEqual([f["titre"] for f in C.vides(fiches)], ["b"])


if __name__ == "__main__":
    unittest.main()
