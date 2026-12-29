import unittest
from explain import load, render


class Comparison(unittest.TestCase):
    def test_screen(self):
        page = render(*load())
        for value in ("$26.00", "$27.00", "$76.00", "$77.00", "−$1.00"):
            self.assertIn(value, page)
        self.assertEqual(page.count('class="changed"'), 3)

    def test_drift(self):
        for i,key,value in [(1,"deposit_id","B-3"), (1,"version",1), (2,"observed_cents",2700),
                            (3,"amount_cents",2700), (4,"cash_postings",2), (1,"total_payout_allocated_cents",7800)]:
            data = load()
            data[i][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                render(*data)
