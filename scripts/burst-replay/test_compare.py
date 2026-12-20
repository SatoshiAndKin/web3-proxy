import unittest

import compare


class ReplayReportTests(unittest.TestCase):
    def record(self):
        images = {"control": {}, "candidate": {}}
        orders = compare.make_orders(images)
        trials = []
        for index, order in enumerate(orders):
            for arm in order:
                reports = {}
                for group in compare.PROFILES:
                    completed = 98 if arm == "control" else 100
                    duration = 30 if group == "singles" or arm == "control" else 31
                    reports[group] = {
                        "elapsed_seconds": duration, "started_at_unix_ns": 1,
                        "offered_items": 100, "offered_packets": 100, "completed": completed,
                        "packets_completed": completed, "dropped_items": 100 - completed,
                        "dropped_packets": 100 - completed, "errors": 0, "p95_ms": 4, "p99_ms": 8,
                    }
                trials.append({"rotation": index, "arm": arm, "host_busy_pct": 70, "reports": reports})
        return {"state": "complete", "images": images, "orders": orders, "trials": trials}

    def test_full_drain_counts_in_completed_rate(self):
        summary = compare.summarize(self.record())
        self.assertAlmostEqual(summary["control"]["completed_rpc_per_s"], 196 / 30)
        self.assertAlmostEqual(summary["candidate"]["completed_rpc_per_s"], 200 / 31)
        self.assertEqual(summary["candidate"]["rotations_ahead"], 0)
        self.assertEqual(summary["control"]["unsent_logical_calls"], 24)

    def test_flags_apparent_win_in_a_less_contended_window(self):
        record = self.record()
        for trial in record["trials"]:
            trial["host"] = {"busy_pct": 70, "psi_some_pct": 5, "runnable_median": 52}
        candidate = record["trials"][1]
        candidate["host"].update(psi_some_pct=1, runnable_median=34)
        for report in candidate["reports"].values():
            report["elapsed_seconds"] = 28
        summary = compare.summarize(record)["candidate"]
        self.assertGreater(summary["vs_control_by_rotation_pct"][0], 0)
        self.assertEqual(summary["host_pair_limits"][0], ["psi_some_pct", "runnable_median"])
        self.assertEqual(summary["comparable_rotations"], 5)
        self.assertLess(summary["comparable_matched_median_pct"], 0)

    def test_older_record_has_no_host_comparable_rotations(self):
        summary = compare.summarize(self.record())["candidate"]
        self.assertEqual(summary["comparable_rotations"], 0)
        self.assertIsNone(summary["comparable_matched_median_pct"])

    def test_requires_all_rotations_and_equal_offers(self):
        record = self.record()
        record["trials"].pop()
        with self.assertRaisesRegex(ValueError, "trial order"):
            compare.summarize(record)
        record = self.record()
        record["trials"][0]["reports"]["batches"]["offered_items"] += 1
        record["trials"][0]["reports"]["batches"]["dropped_items"] += 1
        with self.assertRaisesRegex(ValueError, "same workload"):
            compare.summarize(record)

    def test_three_arms_visit_every_order(self):
        orders = compare.make_orders(["control", "candidate", "second"])
        self.assertEqual(len({tuple(order) for order in orders}), 6)
        for slot in range(3):
            self.assertEqual(sum(order[slot] == "control" for order in orders), 2)

    def test_target_must_be_a_private_http_root(self):
        self.assertEqual(compare.private_endpoint("http://127.0.0.1:1234/"),
                         "http://127.0.0.1:1234/")
        for url in ("https://127.0.0.1:1234/", "http://8.8.8.8:1234/",
                    "http://example.com:1234/", "http://127.0.0.1:1234/rpc"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                compare.private_endpoint(url)


if __name__ == "__main__":
    unittest.main()
