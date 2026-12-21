import unittest

from monitor_release_plan import classify


class PlanTests(unittest.TestCase):
    def test_conservative_routing(self):
        for paths, after, old, new, expected in [
            (["monitor/page.html"], "a", "v1", "v1", "ordinary"),
            (["monitor/page.html"], "a", "v1", "v2", "migration"),
            (["monitor/page.html"], "b", "v2", "v2", "migration"),
            (["monitor/report.go"], "a", "v2", "v2", "review"),
            (["monitor/token_meter_db.go"], "a", "v2", "v2", "migration"),
            (["monitor/page.html", "Dockerfile"], "a", "v2", "v2", "migration"),
            (["monitor/login.html"], "a", "v2", "v1", "blocked"),
            (["monitor/login.html"], "a", None, "v1", "blocked"),
            ([], "a", "v2", "v2", "blocked"),
        ]:
            with self.subTest(paths=paths, after=after, source=old, target=new):
                self.assertEqual(classify(paths, "a", after, old, new)[0], expected)
