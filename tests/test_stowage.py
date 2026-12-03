"""Tests for segmented same-truck stowage, late reductions and certificates.

These cases mirror the task contract:
* search cargo by its original temperature zone and keep the search rank;
* recommend the maximum number of jointly loadable orders, rank tie-break;
* late capacity reductions touch only the named segment;
* confirmed loads keep their place; unloaded cargo is regrouped;
* confirm/reduce ordering follows the ledger posting sequence;
* old certificates are rejected once their recommendation is invalid;
* retries never double-occupy; certificate readback exposes the frozen basis.
"""
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Thread
import json
import subprocess
import sys
import unittest

from service.application import Application
from service.domain import stowage, workflow
from service.errors import ServiceError
from service.http_api import ApiServer
from service.scenario import load_steps, play


def cargo(cid, pallets=1, zone="chilled", origin=None, destination=None, **extra):
    item = {"cargo_id": cid, "zone": zone, "pallets": pallets}
    if origin is not None:
        item["origin"] = origin
    if destination is not None:
        item["destination"] = destination
    item.update(extra)
    return item


class PlannerCoreTests(unittest.TestCase):
    def test_maximum_cardinality_beats_rank_order_greedy(self):
        # One segment, capacity 3.  Rank-first greedy would take R1 (3 pallets,
        # one order); the exact maximum count is R2+R3 (two orders, 3 pallets).
        candidates = [cargo("R1", 3), cargo("R2", 2), cargo("R3", 1)]
        plan = stowage.plan_stowage(candidates, [3])
        self.assertEqual(plan["count"], 2)
        self.assertEqual(plan["selected"], ["R2", "R3"])
        self.assertEqual(plan["selected_ranks"], [2, 3])

    def test_equal_count_tie_uses_original_search_rank(self):
        candidates = [cargo(f"A{i}", 1) for i in range(1, 5)]
        plan = stowage.plan_stowage(candidates, [3])
        self.assertEqual(plan["count"], 3)
        self.assertEqual(plan["selected"], ["A1", "A2", "A3"])
        self.assertEqual(plan["selected_ranks"], [1, 2, 3])

    def test_interval_segments_and_lexicographic_tie(self):
        segments = [{"id": "s0", "capacity": 1}, {"id": "s1", "capacity": 2}]
        candidates = [
            cargo("A", 1, origin=0, destination=2),  # covers both
            cargo("B", 1, origin=0, destination=1),  # segment 0
            cargo("C", 1, origin=1, destination=2),  # segment 1
        ]
        plan = stowage.plan_stowage(candidates, segments)
        # {A,C} and {B,C} both load 2; {A,C} wins because rank 1 is included.
        self.assertEqual(plan["selected"], ["A", "C"])
        self.assertTrue(all(report["within_capacity"] for report in plan["segments"]))

    def test_confirmed_occupancy_is_reserved(self):
        candidates = [cargo("A", 2, origin=0, destination=1),
                      cargo("B", 1, origin=0, destination=1)]
        plan = stowage.plan_stowage(candidates, [3], occupied=[2])
        # Residual on the segment is 1: only B (1 pallet) fits.
        self.assertEqual(plan["selected"], ["B"])
        report = plan["segments"][0]
        self.assertEqual(report["occupied"], 2)
        self.assertEqual(report["selected_pallets"], 1)
        self.assertEqual(report["free"], 0)

    def test_segment_ids_are_resolved(self):
        segments = [{"id": "port", "capacity": 2}, {"id": "yard", "capacity": 2}]
        candidates = [{"cargo_id": "A", "pallets": 1, "segments": ["port"]},
                      {"cargo_id": "B", "pallets": 1, "segments": ["yard"]}]
        plan = stowage.plan_stowage(candidates, segments)
        self.assertEqual(plan["selected"], ["A", "B"])
        self.assertEqual(plan["segments"][0]["orders"][0]["cargo_id"], "A")

    def test_impossible_interval_is_rejected(self):
        with self.assertRaises(ValueError):
            stowage.plan_stowage([cargo("A", 1, origin=0, destination=4)], [2, 2])


class StowageLifecycleCase(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "stowage.sqlite3"
        self.app = Application(self.path, workflow.configure, workflow.ACTIONS,
                               workflow.REPLAY_ACTIONS)

    def call(self, action, data=None, request_id=None):
        return self.app.dispatch(action, {} if data is None else data, request_id)[0]

    def rejects(self, status, code, action, data=None, request_id=None):
        with self.assertRaises(ServiceError) as caught:
            self.call(action, data, request_id)
        self.assertEqual(caught.exception.status, status)
        self.assertEqual(caught.exception.code, code)
        return caught.exception

    def register_route(self, truck="T1", segments=(4, 4)):
        return self.call("register-truck",
                         {"truck_id": truck, "segments": list(segments)})

    def register_zone_cargo(self, items, zone="chilled"):
        return self.call("register-cargo", {"zone": zone, "cargo": items})

    def search(self, zone="chilled", **extra):
        return self.call("search-cargo", {"zone": zone, **extra})

    def recommend(self, truck="T1", search_id=None, cargo_items=None, **extra):
        data = {"truck_id": truck}
        if search_id is not None:
            data["search_id"] = search_id
        if cargo_items is not None:
            data["cargo"] = cargo_items
        data.update(extra)
        return self.call("recommend-stowage", data)

    # -- search and recommendation -----------------------------------------

    def test_search_filters_by_original_zone_and_assigns_rank(self):
        self.register_route()
        self.register_zone_cargo([
            cargo("C1", 1, zone="chilled"),
            cargo("C2", 2, zone="frozen"),
            cargo("C3", 1, zone="chilled"),
        ])
        found = self.search("chilled")
        self.assertEqual(found["total"], 2)
        self.assertEqual(found["ranking"], ["C1", "C3"])
        self.assertEqual([row["rank"] for row in found["results"]], [1, 2])
        frozen = self.search("frozen")
        self.assertEqual(frozen["ranking"], ["C2"])

    def test_recommend_max_group_then_rank_tiebreak_through_search(self):
        self.register_route(segments=(3,))
        self.register_zone_cargo([cargo("R1", 3), cargo("R2", 2), cargo("R3", 1)])
        search_id = self.search()["search_id"]
        recommendation = self.recommend(search_id=search_id)
        self.assertEqual(recommendation["count"], 2)
        self.assertEqual(recommendation["selected"], ["R2", "R3"])
        self.assertEqual(recommendation["selected_ranks"], [2, 3])
        self.assertEqual(recommendation["recommendation"]["algorithm"],
                         stowage.ALGORITHM)

    def test_certificate_carries_immutable_basis_and_survives_restart(self):
        self.register_route(segments=(4, 4))
        items = [cargo("A", 1, origin=0, destination=1),
                 cargo("B", 1, origin=1, destination=2),
                 cargo("C", 2, origin=0, destination=2)]
        self.register_zone_cargo(items)
        search_id = self.search()["search_id"]
        issued = self.recommend(search_id=search_id)
        certificate = issued["certificate"]

        readback = self.call("loading-certificate-status", {"certificate": certificate})
        self.assertEqual(readback["status"], "active")
        basis = readback["basis"]
        self.assertEqual(basis["schema"], stowage.BASIS_SCHEMA)
        self.assertEqual([row["id"] for row in basis["search"]["ranking"]],
                         ["A", "B", "C"])
        self.assertEqual(basis["decision"]["selected"], ["A", "B", "C"])
        self.assertEqual(basis["decision"]["tie_break"], stowage.TIE_BREAK)
        self.assertEqual([segment["capacity"] for segment in basis["truck"]["segments"]],
                         [4, 4])
        self.assertTrue(readback["basis_digest"])

        # A late reduction invalidates the certificate, but the original basis
        # read back from the certificate still shows the recommendation as made.
        self.call("record-capacity-reduction",
                  {"truck_id": "T1", "segment": 0, "reduce": 2})
        self.rejects(409, "recommendation_invalid", "confirm-loading",
                     {"certificate": certificate})
        frozen = self.call("loading-certificate", {"certificate": certificate})
        self.assertEqual(frozen["status"], "invalidated")
        self.assertEqual(frozen["basis"]["decision"]["selected"], ["A", "B", "C"])
        self.assertEqual(frozen["basis"]["plan"][0]["capacity"], 4)
        self.assertEqual(frozen["invalidate_reason"], "capacity_reduced")

        # Persistence across a new Application against the same SQLite file.
        restarted = Application(self.path, workflow.configure, workflow.ACTIONS,
                                 workflow.REPLAY_ACTIONS)
        again = restarted.dispatch("loading-certificate",
                                    {"certificate": certificate})[0]
        self.assertEqual(again["basis"]["decision"]["selected"], ["A", "B", "C"])

    # -- reductions scoped to segments --------------------------------------

    def test_reduction_on_unused_segment_does_not_invalidate_certificate(self):
        self.register_route(truck="T3", segments=(5, 5, 5))
        self.register_zone_cargo([
            cargo("X", 1, origin=0, destination=1),
            cargo("Y", 1, origin=2, destination=3),
        ])
        search_id = self.search()["search_id"]
        certificate = self.recommend(truck="T3", search_id=search_id)["certificate"]
        cut = self.call("record-capacity-reduction",
                        {"truck_id": "T3", "segment": 1, "reduce": 2})
        self.assertEqual(cut["segment"]["capacity_before"], 5)
        self.assertEqual(cut["segment"]["capacity_after"], 3)
        self.assertEqual(cut["invalidated_certificates"], [])
        confirmation = self.call("sign-loading-certificate",
                                {"certificate": certificate})
        self.assertEqual(confirmation["status"], "confirmed")
        status = self.call("truck-status", {"truck_id": "T3"})
        self.assertEqual([s["capacity"] for s in status["segments"]], [5, 3, 5])

    def test_reduction_changes_only_named_segment_in_ledger(self):
        self.register_route(segments=[{"id": "A", "capacity": 6},
                                      {"id": "B", "capacity": 6},
                                      {"id": "C", "capacity": 4}])
        cut = self.call("record-capacity-reduction",
                        {"truck_id": "T1", "segment": "C", "capacity": 2})
        self.assertEqual(cut["posted_seq"], 2)  # truck registration is seq 1
        ledger = self.call("stowage-ledger", {"truck_id": "T1"})
        kinds = [(entry["seq"], entry["kind"]) for entry in ledger["entries"]]
        self.assertIn((2, "capacity_reduction"), kinds)
        status = self.call("truck-capacity", {"truck_id": "T1"})
        self.assertEqual([s["id"] for s in status["segments"]], ["A", "B", "C"])
        self.assertEqual([s["capacity"] for s in status["segments"]], [6, 6, 2])

    # -- confirm before reduction: loaded cargo keeps its place -------------

    def test_confirmed_load_keeps_occupancy_when_later_reduction_shrinks_segment(self):
        self.register_route(segments=(3, 3))
        self.register_zone_cargo([
            cargo("A", 2, origin=0, destination=1),
            cargo("B", 1, origin=0, destination=1),
            cargo("C", 1, origin=1, destination=2),
        ])
        search_id = self.search()["search_id"]
        certificate = self.recommend(search_id=search_id)["certificate"]
        confirmation = self.call("confirm-loading", {"certificate": certificate})
        self.assertEqual(confirmation["selected"], ["A", "B", "C"])

        cut = self.call("record-capacity-reduction",
                        {"truck_id": "T1", "segment": 0, "reduce": 1})  # 3 -> 2
        self.assertEqual(cut["invalidated_certificates"], [])  # cert already confirmed

        status = self.call("truck-status", {"truck_id": "T1"})
        first = status["segments"][0]
        self.assertEqual(first["capacity"], 2)
        self.assertEqual(first["occupied"], 3)  # A(2)+B(1) still占位
        self.assertEqual(status["loaded_cargo_ids"], ["A", "B", "C"])

        # The confirmed certificate still reads back as confirmed with basis.
        readback = self.call("loading-certificate", {"certificate": certificate})
        self.assertEqual(readback["status"], "confirmed")
        self.assertIsNotNone(readback["confirmation"])

        # Regrouping excludes loaded orders and subtracts their occupancy.
        next_plan = self.recommend(search_id=search_id)
        self.assertEqual(next_plan["selected"], [])
        self.assertEqual(set(next_plan["recommendation"]["excluded_loaded"]),
                         {"A", "B", "C"})

        ledger = self.call("stowage-ledger", {"truck_id": "T1"})
        seq_by_kind = {entry["kind"]: entry["seq"] for entry in ledger["entries"]}
        self.assertLess(seq_by_kind["loading_confirmation"],
                        seq_by_kind["capacity_reduction"])

    # -- reduction first: old cert rejected, regroup and load ---------------

    def test_reduction_then_old_cert_rejected_regroup_new_cert_and_confirm(self):
        self.register_route(segments=(4, 4))
        items = [cargo("A", 1, origin=0, destination=1),
                 cargo("B", 1, origin=1, destination=2),
                 cargo("C", 2, origin=0, destination=2)]
        self.register_zone_cargo(items)
        search_id = self.search()["search_id"]
        old = self.recommend(search_id=search_id)
        old_cert = old["certificate"]
        self.assertEqual(old["selected"], ["A", "B", "C"])

        cut = self.call("record-capacity-reduction",
                        {"truck_id": "T1", "segment": 0, "reduce": 2})  # 4 -> 2
        self.assertEqual(cut["invalidated_certificates"], [old_cert])

        self.rejects(409, "recommendation_invalid", "confirm-loading",
                     {"certificate": old_cert})

        regrouped = self.call("regroup-stowage", {"certificate": old_cert})
        self.assertEqual(regrouped["regrouped_from"], old_cert)
        # Under capacities [2, 4] the max count is 2; {A,B} beats {B,C} by rank.
        self.assertEqual(regrouped["selected"], ["A", "B"])
        new_cert = regrouped["certificate"]
        self.assertNotEqual(new_cert, old_cert)

        confirmation = self.call("confirm-loading", {"certificate": new_cert})
        self.assertEqual(confirmation["status"], "confirmed")
        self.assertEqual([(o["index"], o["occupied_after"])
                          for o in confirmation["occupancy"]], [(0, 1), (1, 1)])

        # Domain-level retry of the same visa returns the same confirmation and
        # adds no occupancy.
        retry = self.call("confirm-loading", {"certificate": new_cert})
        self.assertEqual(retry["confirmation_id"], confirmation["confirmation_id"])
        self.assertTrue(retry["replayed"])
        with self.app.storage.connection() as db:
            rows = db.execute(
                "SELECT COUNT(*) AS n FROM segment_occupancy "
                "WHERE confirmation_id=?", (confirmation["confirmation_id"],)
            ).fetchone()["n"]
            total = db.execute("SELECT COUNT(*) AS n FROM segment_occupancy").fetchone()["n"]
        self.assertEqual(rows, 2)  # A on segment 0, B on segment 1
        self.assertEqual(total, 2)

        # Idempotency-Key retry through the application receipt layer.
        first, replayed_first = self.app.dispatch(
            "confirm-loading", {"certificate": new_cert}, "visa-retry-key")
        second, replayed_second = self.app.dispatch(
            "confirm-loading", {"certificate": new_cert}, "visa-retry-key")
        self.assertFalse(replayed_first)
        self.assertTrue(replayed_second)
        self.assertEqual(first["confirmation_id"], second["confirmation_id"])
        with self.app.storage.connection() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) AS n FROM segment_occupancy")
                             .fetchone()["n"], 2)

    def test_keyed_retry_of_reduction_posts_once(self):
        self.register_route(segments=(4, 4))
        payload = {"truck_id": "T1", "segment": 0, "reduce": 1}
        first, replayed = self.app.dispatch(
            "record-capacity-reduction", payload, "cut-retry-key")
        second, replayed_again = self.app.dispatch(
            "record-capacity-reduction", payload, "cut-retry-key")
        self.assertFalse(replayed)
        self.assertTrue(replayed_again)
        self.assertEqual(first["posted_seq"], second["posted_seq"])
        status = self.call("truck-status", {"truck_id": "T1"})
        self.assertEqual(status["segments"][0]["capacity"], 3)  # 4 - 1, not 2

    # -- concurrency --------------------------------------------------------

    def test_concurrent_confirm_and_reduction_follow_ledger_order(self):
        self.register_route(segments=(4, 4))
        self.register_zone_cargo([cargo("R1", 1, origin=0, destination=1)])
        search_id = self.search()["search_id"]
        certificate = self.recommend(search_id=search_id)["certificate"]

        barrier = Barrier(2)
        outcomes = {}

        def confirm():
            barrier.wait()
            try:
                result = self.app.dispatch(
                    "confirm-loading", {"certificate": certificate})[0]
                outcomes["confirm"] = ("ok", result["posted_seq"])
            except ServiceError as exc:
                outcomes["confirm"] = ("error", exc.code)

        def reduce():
            barrier.wait()
            result = self.app.dispatch(
                "record-capacity-reduction",
                {"truck_id": "T1", "segment": 0, "reduce": 1})[0]
            outcomes["reduce"] = result["posted_seq"]

        threads = [Thread(target=confirm), Thread(target=reduce)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
            self.assertFalse(thread.is_alive())

        with self.app.storage.connection() as db:
            occupancy = db.execute(
                "SELECT COUNT(*) AS n FROM segment_occupancy WHERE truck_id='T1'"
            ).fetchone()["n"]
            record = db.execute(
                "SELECT status, invalidate_reason FROM stowage_recommendation "
                "WHERE certificate=?", (certificate,)).fetchone()
        if outcomes["confirm"][0] == "ok":
            # Confirmation's ledger entry committed first: the load is kept.
            self.assertEqual(occupancy, 1)
            self.assertEqual(record["status"], "confirmed")
            self.assertLess(outcomes["confirm"][1], outcomes["reduce"])
        else:
            # Reduction committed first: the old certificate is refused.
            self.assertEqual(outcomes["confirm"][1], "recommendation_invalid")
            self.assertEqual(occupancy, 0)
            self.assertEqual(record["status"], "invalidated")
            self.assertEqual(record["invalidate_reason"], "capacity_reduced")

    def test_parallel_keyed_visa_retries_occupy_once(self):
        self.register_route(segments=(4,))
        self.register_zone_cargo([cargo("R1", 1)])
        certificate = self.recommend(search_id=self.search()["search_id"])["certificate"]
        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(
                lambda _: self.app.dispatch(
                    "confirm-loading", {"certificate": certificate}, "same-visa-key"),
                range(10)))
        self.assertEqual(sum(not replayed for _, replayed in results), 1)
        self.assertEqual({result["confirmation_id"] for result, _ in results},
                         {results[0][0]["confirmation_id"]})
        with self.app.storage.connection() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) AS n FROM segment_occupancy")
                             .fetchone()["n"], 1)

    # -- validation and aliases --------------------------------------------

    def test_unknown_certificate_and_truck_return_404(self):
        self.rejects(404, "certificate_unknown", "loading-certificate",
                     {"certificate": "CERT-NOPE"})
        self.rejects(404, "certificate_unknown", "confirm-loading",
                     {"certificate": "CERT-NOPE"})
        self.rejects(404, "truck_unknown", "record-capacity-reduction",
                     {"truck_id": "GHOST", "segment": 0, "reduce": 1})
        self.register_route()
        self.rejects(404, "segment_unknown", "record-capacity-reduction",
                     {"truck_id": "T1", "segment": 9, "reduce": 1})

    def test_invalid_inputs_return_422(self):
        self.rejects(422, "invalid_action_input", "register-truck",
                     {"truck_id": "T2", "segments": [{"id": "x", "capacity": -1}]})
        self.rejects(422, "invalid_action_input", "search-cargo", {})
        self.rejects(422, "invalid_action_input", "recommend-stowage", {})
        self.rejects(422, "invalid_action_input", "register-cargo",
                     {"cargo": [{"cargo_id": "Z", "pallets": 1}]})  # no zone

    def test_conflicting_truck_registration_is_409(self):
        self.register_route(segments=(4, 4))
        self.rejects(409, "truck_immutable", "register-truck",
                     {"truck_id": "T1", "segments": [9, 9]})

    def test_convention_aliases_all_drive_the_same_workflow(self):
        self.call("register-route", {"truck_id": "ALIAS", "segments": [3, 3]})
        self.call("ingest-cargo", {"cargo": [
            cargo("A", 1, origin=0, destination=1, zone="reefer"),
            cargo("B", 1, origin=1, destination=2, zone="reefer")]})
        found = self.call("cargo-search", {"zone": "reefer"})
        self.assertEqual(found["ranking"], ["A", "B"])
        plan = self.call("plan-stowage",
                         {"truck_id": "ALIAS", "search_id": found["search_id"]})
        self.assertEqual(plan["selected"], ["A", "B"])
        cut = self.call("reduce-capacity",
                        {"truck_id": "ALIAS", "segment": "S0", "reduce": 1})
        self.assertEqual(cut["segment"]["capacity_after"], 2)
        self.assertEqual(cut["capacity"], 2)
        # The plan above covered S0 via A, so its certificate is now invalid.
        self.rejects(409, "recommendation_invalid", "sign-loading",
                     {"certificate": plan["certificate"]})
        readback = self.call("get-loading-certificate",
                             {"certificate": plan["certificate"]})
        self.assertEqual(readback["status"], "invalidated")
        history = self.call("certificate-history", {"truck_id": "ALIAS"})
        self.assertEqual(history["total"], 1)

    def test_tender_source_search_uses_named_original_policy_bands(self):
        # Pre-cutover broad dictionary: "reefer" is the broad chilled band.
        legacy_settings = {
            "bands": {"chilled": [0, 7], "frozen": [-25, -18]},
            "aliases": {"reefer": "chilled"},
            "markets": ["north"],
        }
        self.call("stage-facets", {"version": "legacy", "settings": legacy_settings})
        self.call("activate-facets", {"version": "legacy", "starts": "2026-10-01"})
        # New narrow contract dictionary that would exclude the record below.
        narrow_settings = {
            "bands": {"cold": [2, 3]},
            "aliases": {"reefer": "cold"},
            "markets": ["north"],
        }
        self.call("stage-facets", {"version": "narrow", "settings": narrow_settings})
        self.call("activate-facets",
                  {"version": "narrow", "starts": "2026-10-10"})
        self.call("index-tender", {"key": "TENDER-1", "revision": 1, "data": {
            "market": "north", "degrees_low": 0, "degrees_high": 6,
            "closes": "2026-10-25", "pallets": 5, "commodity": "butter"}})

        # Stowage search explicitly recalls by the ORIGINAL broad zone version,
        # even though the active policy is the narrow cutover.
        found = self.call("search-cargo", {
            "source": "tenders", "zone": "reefer", "day": "2026-10-11",
            "original_policy_version": "legacy"})
        self.assertEqual(found["total"], 1)
        self.assertEqual(found["ranking"], ["TENDER-1"])
        self.assertEqual(found["zone"], "chilled")

        # Without an original band dictionary the tender source is inadmissible.
        self.rejects(422, "invalid_action_input", "search-cargo",
                     {"source": "tenders", "zone": "chilled"})


class StowageHttpApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = TemporaryDirectory()
        cls.addClassCleanup(cls.directory.cleanup)
        cls.app = Application(Path(cls.directory.name) / "http.sqlite3",
                              workflow.configure, workflow.ACTIONS,
                              workflow.REPLAY_ACTIONS)
        cls.api = ApiServer(("127.0.0.1", 0), cls.app)
        cls.addClassCleanup(cls.api.server_close)
        worker = Thread(target=cls.api.serve_forever,
                        kwargs={"poll_interval": 0.02}, daemon=True)
        worker.start()
        cls.addClassCleanup(worker.join, 2)
        cls.addClassCleanup(cls.api.shutdown)

    def request(self, method, path, body=None, headers=None):
        conn = HTTPConnection(*self.api.server_address, timeout=5)
        self.addCleanup(conn.close)
        raw = None if body is None else json.dumps(body).encode("utf-8")
        merged = {"Content-Type": "application/json"}
        merged.update(headers or {})
        conn.request(method, path, raw, merged)
        response = conn.getresponse()
        payload = json.loads(response.read())
        return response.status, payload

    def post(self, action, body, headers=None):
        return self.request("POST", f"/v1/actions/{action}", body, headers)

    def test_http_chain_discovery_reduction_rejection_and_retry(self):
        status, actions = self.request("GET", "/v1/actions")
        self.assertEqual(status, 200)
        for name in ("search-cargo", "recommend-stowage",
                     "record-capacity-reduction", "confirm-loading",
                     "loading-certificate"):
            self.assertIn(name, actions["actions"])

        code, body = self.post("register-truck",
                              {"truck_id": "HTTP-T", "segments": [4, 4]})
        self.assertEqual(code, 200, body)
        code, body = self.post("register-cargo", {"cargo": [
            cargo("A", 1, origin=0, destination=1),
            cargo("B", 1, origin=1, destination=2),
            cargo("C", 2, origin=0, destination=2)]})
        self.assertEqual(code, 200, body)
        code, found = self.post("search-cargo", {"zone": "chilled"})
        self.assertEqual(code, 200, found)
        self.assertEqual(found["result"]["ranking"], ["A", "B", "C"])

        code, issued = self.post("recommend-stowage",
                                {"truck_id": "HTTP-T", "search_id": found["result"]["search_id"]})
        self.assertEqual(code, 200, issued)
        certificate = issued["result"]["certificate"]
        self.assertEqual(issued["result"]["selected"], ["A", "B", "C"])

        code, cut = self.post("record-capacity-reduction",
                              {"truck_id": "HTTP-T", "segment": 0, "reduce": 2})
        self.assertEqual(code, 200, cut)
        self.assertEqual(cut["result"]["invalidated_count"], 1)

        code, rejected = self.post("confirm-loading", {"certificate": certificate})
        self.assertEqual(code, 409)
        self.assertEqual(rejected["error"]["code"], "recommendation_invalid")

        code, regrouped = self.post("regroup-stowage", {"certificate": certificate})
        self.assertEqual(code, 200, regrouped)
        new_cert = regrouped["result"]["certificate"]
        self.assertEqual(regrouped["result"]["selected"], ["A", "B"])

        headers = {"Idempotency-Key": "http-visa-1"}
        code, first = self.post("confirm-loading", {"certificate": new_cert}, headers)
        self.assertEqual(code, 200, first)
        self.assertFalse(first["replayed"])
        code, second = self.post("confirm-loading", {"certificate": new_cert}, headers)
        self.assertEqual(code, 200, second)
        self.assertTrue(second["replayed"])
        self.assertEqual(first["result"]["confirmation_id"],
                         second["result"]["confirmation_id"])

        code, readback = self.request(
            "GET", "/health")
        self.assertEqual(code, 200)
        code, proof = self.post("loading-certificate", {"certificate": new_cert})
        self.assertEqual(code, 200, proof)
        self.assertEqual(proof["result"]["status"], "confirmed")
        self.assertEqual(proof["result"]["basis"]["decision"]["selected"], ["A", "B"])


class StowageScenarioFixtureTests(unittest.TestCase):
    def test_stowage_demo_fixture_plays_end_to_end(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        app = Application(Path(directory.name) / "scenario.sqlite3",
                          workflow.configure, workflow.ACTIONS)
        steps = load_steps("fixtures/stowage-demo.json")
        result = play(app, steps)
        self.assertEqual(result["passed"], len(steps))
        self.assertTrue(app.recent_actions())


class StowageCliTests(unittest.TestCase):
    def test_cli_runs_stowage_action_and_emits_json_error(self):
        repo_root = Path(__file__).resolve().parents[1]
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        db_path = Path(directory.name) / "cli.sqlite3"
        completed = subprocess.run(
            [sys.executable, "-m", "service", "--db", str(db_path),
             "search-cargo", "--json", json.dumps({"zone": "chilled"})],
            check=False, capture_output=True, text=True, cwd=repo_root)
        # Empty cargo pool is a successful empty search.
        self.assertEqual(completed.returncode, 0, completed.stderr)
        payload = json.loads(completed.stdout)
        self.assertEqual(payload["result"]["total"], 0)

        bad = subprocess.run(
            [sys.executable, "-m", "service", "--db", str(db_path),
             "recommend-stowage", "--json", "{}"],
            check=False, capture_output=True, text=True, cwd=repo_root)
        self.assertEqual(bad.returncode, 2)
        self.assertIn('"code":"invalid_action_input"', bad.stderr)


if __name__ == "__main__":
    unittest.main()
