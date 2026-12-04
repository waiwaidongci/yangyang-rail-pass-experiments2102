"""Tests for atomic same-layer bucket quota reallocation.

The statement under test is the Chinese operator requirement:
several experiments in one layer receive one coordinated bucket quota batch;
an experiment shares its bucket set across all covered markets; experiments
sharing a market are exclusive; receipted buckets stay with their original
owner and receipted blanks stay blank; free buckets may be split; exact quota
counts publish together or the whole batch keeps the old plan; concurrent
routing uses one plan per batch and event retries read the original receipt.
"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import threading
import unittest

from service.application import Application
from service.domain import assignment, workflow
from service.scenario import load_steps, play
from tests._rail_support import JOURNEY, LAYER, MARKET, VARIANT, RailSupport

EAST = "east-district"
SCOPE = {"journey": JOURNEY, "market": MARKET, "layer": LAYER}


class RailQuotaPlanning(RailSupport):
    def experiment(self, name, start, end, markets=(MARKET,), revision=1, arms=None):
        data = {
            "journey": JOURNEY,
            "experiment": name,
            "revision": revision,
            "layer": LAYER,
            "slot_start": start,
            "slot_end": end,
            "markets": list(markets),
            "alternatives": arms or [
                {"plan": VARIANT, "weight": 9999},
                {"plan": "standard", "weight": 1},
            ],
            "note": f"quota-{name}",
        }
        self.call("write_experiment", **data)
        return self.call("activate_experiment", journey=JOURNEY, experiment=name, revision=revision)

    def bucket_for_rider(self, rider, market=MARKET, layer=LAYER):
        seed, rider_hash = assignment.fingerprint(self.db, JOURNEY, rider)
        return assignment.number(
            seed, "layer-slot-v1", JOURNEY, rider_hash, market, layer,
        )

    def rider_for_bucket(self, bucket, market=MARKET, layer=LAYER):
        for index in range(50_000):
            rider = f"quota-find-{market}-{layer}-{bucket}-{index}"
            if self.bucket_for_rider(rider, market, layer) == bucket:
                return rider
        raise AssertionError(f"Could not find a rider hashing to bucket {bucket}")

    def quota(self, quotas, batch_id=None, **extra):
        data = {"journey": JOURNEY, "layer": LAYER, "quotas": quotas}
        if batch_id is not None:
            data["batch_id"] = batch_id
        data.update(extra)
        return self.call("adjust_quotas", **data)

    def route(self, event, rider, market=MARKET, **extra):
        return self.call(
            "route_event",
            event=event, rider_key=rider, journey=JOURNEY,
            market=market, layer=LAYER, **extra,
        )

    def assignment_map(self, result):
        return {item["experiment"]: set(item["buckets"]) for item in result["assignments"]}

    def test_successful_batch_publishes_exact_counts_and_drives_routing(self):
        self.experiment("alpha", 0, 5000)
        self.experiment("beta", 5000, 10000)

        result = self.quota(
            [{"experiment": "alpha", "quota": 6000}, {"experiment": "beta", "quota": 3000}],
            batch_id="quota-basic",
        )

        self.assertTrue(result["applied"])
        self.assertEqual(result["status"], "applied")
        self.assertEqual(result["version"], 1)
        by_name = {item["experiment"]: item for item in result["assignments"]}
        self.assertEqual(by_name["alpha"]["quota"], 6000)
        self.assertEqual(by_name["beta"]["quota"], 3000)
        self.assertEqual(by_name["alpha"]["ranges"], [[0, 6000]])
        self.assertEqual(by_name["beta"]["ranges"], [[6000, 9000]])
        sets = self.assignment_map(result)
        self.assertEqual(len(sets["alpha"]), 6000)
        self.assertEqual(len(sets["beta"]), 3000)
        self.assertFalse(sets["alpha"] & sets["beta"])

        state = self.db.execute(
            "SELECT version, active_plan_id FROM rail_quota_state "
            "WHERE journey=? AND layer=?", (JOURNEY, LAYER),
        ).fetchone()
        self.assertEqual(state["version"], 1)
        self.assertEqual(state["active_plan_id"], result["plan_id"])

        alpha_rider = self.rider_for_bucket(100)
        alpha_reply = self.route("quota-alpha-event", alpha_rider)
        alpha_decision = alpha_reply["decision"]
        self.assertEqual(alpha_decision["layer_bucket"], 100)
        self.assertEqual(alpha_decision["experiment"], "alpha")
        self.assertEqual(alpha_decision["quota_plan_id"], result["plan_id"])
        self.assertEqual(alpha_decision["quota_version"], 1)

        beta_rider = self.rider_for_bucket(7000)
        beta_decision = self.route("quota-beta-event", beta_rider)["decision"]
        self.assertEqual((beta_decision["layer_bucket"], beta_decision["experiment"]), (7000, "beta"))

        blank_rider = self.rider_for_bucket(9500)
        blank_decision = self.route("quota-blank-event", blank_rider)["decision"]
        self.assertEqual(blank_decision["layer_bucket"], 9500)
        self.assertIsNone(blank_decision["experiment"])
        self.assertEqual(blank_decision["disposition"], "holdout")
        self.assertEqual(blank_decision["quota_version"], 1)
        self.assertEqual(blank_decision["quota_plan"]["ownership"], "quota_blank")
        self.assertEqual(blank_decision["allocation_window"], [9500, 9501])

        retry = self.route("quota-alpha-event", alpha_rider)
        self.assertEqual(retry["sequence"], alpha_reply["sequence"])
        self.assertEqual(retry["decision"], alpha_reply["decision"])
        self.assertEqual(
            self.db.execute(
                "SELECT COUNT(*) AS c FROM rail_decisions WHERE event='quota-alpha-event'"
            ).fetchone()["c"],
            1,
        )

        summary = self.call(
            "routing_summary", journey=JOURNEY, market=MARKET, layer=LAYER,
        )["allocation"]
        self.assertEqual(summary["allocated_basis_points"], 9000)
        self.assertEqual(summary["holdout_basis_points"], 1000)
        self.assertEqual(
            {slot["experiment"]: slot["quota"] for slot in summary["slots"]},
            {"alpha": 6000, "beta": 3000},
        )

    def test_receipted_buckets_keep_original_owner_across_reallocation(self):
        self.experiment("alpha", 0, 5000)
        self.experiment("beta", 5000, 10000)
        alpha_rider = self.rider_for_bucket(123)
        beta_rider = self.rider_for_bucket(7777)
        old_alpha = self.route("old-alpha-receipt", alpha_rider)
        old_beta = self.route("old-beta-receipt", beta_rider)
        self.assertEqual(old_alpha["decision"]["experiment"], "alpha")
        self.assertEqual(old_beta["decision"]["experiment"], "beta")

        result = self.quota({"alpha": 5500, "beta": 4000}, batch_id="quota-sticky")
        by_name = {item["experiment"]: item for item in result["assignments"]}
        alpha_buckets = set(by_name["alpha"]["buckets"])
        beta_buckets = set(by_name["beta"]["buckets"])
        self.assertIn(123, alpha_buckets)
        self.assertIn(7777, beta_buckets)
        self.assertEqual(by_name["alpha"]["ranges"], [[0, 5500]])
        self.assertEqual(by_name["beta"]["ranges"], [[5500, 9500]])
        self.assertFalse(alpha_buckets & beta_buckets)

        new_alpha = self.route("new-alpha-after-reallocation", alpha_rider)["decision"]
        new_beta = self.route("new-beta-after-reallocation", beta_rider)["decision"]
        self.assertEqual((new_alpha["layer_bucket"], new_alpha["experiment"]), (123, "alpha"))
        self.assertEqual((new_beta["layer_bucket"], new_beta["experiment"]), (7777, "beta"))

        retry_alpha = self.route("old-alpha-receipt", alpha_rider)
        retry_beta = self.route("old-beta-receipt", beta_rider)
        self.assertEqual(retry_alpha["sequence"], old_alpha["sequence"])
        self.assertEqual(retry_beta["sequence"], old_beta["sequence"])
        self.assertEqual(retry_alpha["decision"], old_alpha["decision"])
        readback = self.call("audit_event", event="old-beta-receipt")
        self.assertEqual(readback["sequence"], old_beta["sequence"])
        self.assertEqual(readback["decision"], old_beta["decision"])

    def test_receipted_blank_bucket_remains_blank(self):
        blank_rider = self.rider_for_bucket(4321)
        before = self.route("blank-before-quota", blank_rider)["decision"]
        self.assertEqual(before["layer_bucket"], 4321)
        self.assertIsNone(before["experiment"])
        self.assertEqual(before["disposition"], "holdout")

        self.revision(slot_start=0, slot_end=10000)
        self.activate()
        result = self.quota({"one-click": 5000}, batch_id="quota-blank-sticky")
        assignment = result["assignments"][0]
        buckets = set(assignment["buckets"])
        self.assertNotIn(4321, buckets)
        self.assertEqual(assignment["ranges"], [[0, 4321], [4322, 5001]])

        after = self.route("blank-after-quota", blank_rider)["decision"]
        self.assertEqual(after["layer_bucket"], 4321)
        self.assertIsNone(after["experiment"])
        self.assertEqual(after["disposition"], "holdout")
        self.assertEqual(after["quota_version"], 1)

    def test_infeasible_pinned_quota_retains_entire_old_scheme(self):
        self.experiment("alpha", 0, 5000)
        rider = self.rider_for_bucket(123)
        old = self.route("pinned-old-receipt", rider)
        self.assertEqual(old["decision"]["experiment"], "alpha")

        failed = self.quota({"alpha": 0}, batch_id="quota-infeasible-pin")
        self.assertFalse(failed["applied"])
        self.assertEqual(failed["status"], "retained")
        self.assertIn("locked", failed["reason"])
        self.assertEqual(failed["current_version"], 0)

        status = self.call("quota_status", journey=JOURNEY, layer=LAYER)
        self.assertFalse(status["active"])
        self.assertIsNone(status["plan_id"])
        self.assertEqual(status["assignments"][0]["ranges"], [[0, 5000]])

        after = self.route("pinned-after-failed-batch", rider)["decision"]
        self.assertEqual(after["experiment"], "alpha")
        self.assertIsNone(after["quota_plan_id"])
        retry = self.route("pinned-old-receipt", rider)
        self.assertEqual(retry["sequence"], old["sequence"])

        with self.assertRaises(ValueError):
            self.quota({"alpha": 0}, batch_id="quota-strict-failure", strict=True)

    def test_market_capacity_overflow_retains_old_ranges(self):
        self.experiment("alpha", 0, 5000)
        self.experiment("beta", 5000, 10000)

        failed = self.quota(
            [{"experiment": "alpha", "quota": 6000}, {"experiment": "beta", "quota": 5000}],
            batch_id="quota-capacity-overflow",
        )
        self.assertFalse(failed["applied"])
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) AS c FROM rail_quota_plans").fetchone()["c"], 0,
        )
        status = self.call("quota_status", journey=JOURNEY, layer=LAYER)
        self.assertEqual([item["experiment"] for item in status["assignments"]], ["alpha", "beta"])

        rider = self.rider_for_bucket(7000)
        decision = self.route("overflow-still-beta", rider)["decision"]
        self.assertEqual(decision["experiment"], "beta")
        self.assertIsNone(decision["quota_plan_id"])

    def test_disjoint_market_experiments_may_reuse_bucket_coordinates(self):
        self.experiment("north-only", 0, 10000, markets=(MARKET,))
        self.experiment("east-only", 0, 10000, markets=(EAST,))

        result = self.quota(
            {"north-only": 5000, "east-only": 5000}, batch_id="quota-cross-market",
        )
        sets = self.assignment_map(result)
        self.assertEqual(len(sets["north-only"] & sets["east-only"]), 5000)

        north_rider = self.rider_for_bucket(1234, market=MARKET)
        east_rider = self.rider_for_bucket(1234, market=EAST)
        north = self.route("cross-market-north", north_rider, market=MARKET)["decision"]
        east = self.route("cross-market-east", east_rider, market=EAST)["decision"]
        self.assertEqual((north["layer_bucket"], north["experiment"]), (1234, "north-only"))
        self.assertEqual((east["layer_bucket"], east["experiment"]), (1234, "east-only"))

    def test_route_set_uses_current_plan_and_retrying_set_replays_numbers(self):
        self.experiment("alpha", 0, 5000)
        self.experiment("beta", 5000, 10000)
        self.quota({"alpha": 6000, "beta": 3000}, batch_id="quota-for-set")
        events = [
            {"event": f"group-event-{index}", "rider_key": f"group-rider-{index}", **SCOPE}
            for index in range(6)
        ]

        first = self.call("route_set", events=events)
        self.assertEqual(first["count"], 6)
        self.assertEqual(
            {item["decision"]["quota_version"] for item in first["events"]}, {1},
        )
        sequences = [item["sequence"] for item in first["events"]]

        retry = self.call("route_set", events=events)
        self.assertEqual(
            [item["sequence"] for item in retry["events"]], sequences,
        )
        for event in events:
            self.assertEqual(
                self.db.execute(
                    "SELECT COUNT(*) AS c FROM rail_decisions WHERE event=?", (event["event"],)
                ).fetchone()["c"],
                1,
            )

    def test_batch_id_is_idempotent_and_rejects_payload_reuse(self):
        self.live()
        first = self.quota({"one-click": 1000}, batch_id="same-quota-batch")
        second = self.quota({"one-click": 1000}, batch_id="same-quota-batch")
        self.assertTrue(second["idempotent"])
        self.assertTrue(second["replayed"])
        self.assertEqual(second["plan_id"], first["plan_id"])
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) AS c FROM rail_quota_plans").fetchone()["c"], 1,
        )
        with self.assertRaises(ValueError):
            self.quota({"one-click": 2000}, batch_id="same-quota-batch")


class QuotaConcurrencyAndDurability(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "quota-concurrency.sqlite3"
        self.app = Application(self.path, workflow.configure, workflow.ACTIONS, ())
        self.app.dispatch("create_journey", {
            "journey": JOURNEY, "default_plan": "standard", "markets": [MARKET, EAST],
        })
        self.app.dispatch("configure_seed", {
            "journey": JOURNEY, "allocation_seed": "commute-demo-seed-77",
        })
        arms = [{"plan": VARIANT, "weight": 9999}, {"plan": "standard", "weight": 1}]
        for name, start, end in (("alpha", 0, 5000), ("beta", 5000, 10000)):
            self.app.dispatch("write_experiment", {
                "journey": JOURNEY, "experiment": name, "revision": 1, "layer": LAYER,
                "slot_start": start, "slot_end": end, "markets": [MARKET],
                "alternatives": arms, "note": name,
            })
            self.app.dispatch("activate_experiment", {
                "journey": JOURNEY, "experiment": name, "revision": 1,
            })

    def dispatch(self, action, data):
        return self.app.dispatch(action, data)

    def test_concurrent_adjustment_group_and_event_retry_are_linearized(self):
        barrier = threading.Barrier(10)
        group_events = [
            {"event": f"race-group-{index}", "rider_key": f"race-group-rider-{index}", **SCOPE}
            for index in range(6)
        ]

        def adjust():
            barrier.wait(timeout=10)
            return self.dispatch("adjust_quotas", {
                "journey": JOURNEY, "layer": LAYER, "batch_id": "race-quota",
                "quotas": [{"experiment": "alpha", "quota": 6000},
                           {"experiment": "beta", "quota": 3000}],
            })

        def route_group():
            barrier.wait(timeout=10)
            return self.dispatch("route_set", {"events": group_events})

        def retry_same_event():
            barrier.wait(timeout=10)
            return self.dispatch("route_event", {
                **SCOPE, "event": "race-same-event", "rider_key": "race-same-rider",
            })

        with ThreadPoolExecutor(max_workers=10) as pool:
            quota_future = pool.submit(adjust)
            group_future = pool.submit(route_group)
            retry_futures = [pool.submit(retry_same_event) for _ in range(8)]
            quota_result, _ = quota_future.result(timeout=30)
            group_result, _ = group_future.result(timeout=30)
            retry_results = [future.result(timeout=30)[0] for future in retry_futures]

        self.assertTrue(quota_result["applied"])
        self.assertEqual(quota_result["version"], 1)
        group_versions = {item["decision"].get("quota_version") for item in group_result["events"]}
        self.assertEqual(len(group_versions), 1)
        self.assertIn(next(iter(group_versions)), (None, 1))
        retry_sequences = {item["sequence"] for item in retry_results}
        self.assertEqual(len(retry_sequences), 1)

        with self.app.storage.connection() as db:
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) AS c FROM rail_decisions WHERE event='race-same-event'"
                ).fetchone()["c"], 1,
            )
            for event in group_events:
                self.assertEqual(
                    db.execute(
                        "SELECT COUNT(*) AS c FROM rail_decisions WHERE event=?", (event["event"],)
                    ).fetchone()["c"], 1,
                )
            self.assertTrue(workflow.audit.verify(db, {})["valid"])

        readback, replayed = self.dispatch("audit_event", {"event": "race-same-event"})
        self.assertFalse(replayed)  # Domain read action has no transport receipt cache.
        self.assertEqual(readback["sequence"], next(iter(retry_sequences)))

        restarted = Application(self.path, workflow.configure, workflow.ACTIONS, ())
        status = restarted.dispatch("quota_status", {
            "journey": JOURNEY, "layer": LAYER,
        })[0]
        self.assertEqual(status["version"], 1)
        self.assertEqual({item["experiment"]: item["quota"] for item in status["assignments"]},
                         {"alpha": 6000, "beta": 3000})
        routed = restarted.dispatch("route_event", {
            **SCOPE, "event": "post-restart-quota-event", "rider_key": "post-restart-quota-rider",
        })[0]
        self.assertEqual(routed["decision"]["quota_version"], 1)
        with restarted.storage.connection() as db:
            self.assertTrue(workflow.audit.verify(db, {})["valid"])


class QuotaDemoFixture(unittest.TestCase):
    def test_quota_demo_fixture_plays_against_real_sqlite(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        app = Application(
            Path(directory.name) / "quota-demo.sqlite3",
            workflow.configure,
            workflow.ACTIONS,
        )
        steps = load_steps(Path(__file__).parents[1] / "fixtures" / "quota-demo.json")
        result = play(app, steps)
        self.assertEqual(result["passed"], len(steps))
        self.assertTrue(all(step.action in workflow.ACTIONS for step in steps))


if __name__ == "__main__":
    unittest.main()
