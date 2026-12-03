"""Segmented cold-chain stowage: original-zone search, max-cardinality
same-truck grouping, late segment capacity reductions and loading
certificates.

Business contract (task specification)
--------------------------------------
* Cargo is recalled by its **original temperature zone** (``zone``), never by
  the switched contract facets.  The order returned by ``search-cargo`` is the
  original search ranking; rank 1 is the most preferred tie-break order.
* One truck runs an ordered list of route **segments** (路段).  A cargo order
  occupies a contiguous interval of stops and therefore consumes its pallet
  count on every segment it covers.
* ``recommend-stowage`` returns the **largest number of orders** that can all
  be loaded together under every segment capacity.  When several feasible
  groups have the same size, the group whose inclusion vector is earliest in
  the original search ranking wins (lexicographic rank tie-break).
* A late ``record-capacity-reduction`` posting changes **only the named
  segment**.  Recommendations still active and covering that segment are
  invalidated; certificates on untouched segments remain usable.
* Cargo already confirmed for loading keeps shipping and keeps occupying its
  pallets.  Re-running a recommendation subtracts that occupancy and excludes
  loaded orders, so the unloaded cargo is regrouped from current state.
* Confirmation and reduction are serialized by the write transaction
  (``BEGIN IMMEDIATE``) and their order is the order of the unified
  ``stowage_posting`` sequence (入账先后).  A certificate whose recommendation
  was invalidated is rejected with HTTP 409 ``recommendation_invalid``.
* Confirming the same certificate twice (or retrying with an
  Idempotency-Key) creates exactly one occupancy set.
* Reading a certificate back returns the immutable basis captured at
  recommendation time: the original search query/ranking, the segment
  capacities, the occupancy watermark, the optimizer rule and the per-segment
  load calculation.

The pure planner (:func:`plan_stowage`) is framework and database free so it
can be unit tested directly.
"""
import json
import re
import secrets

from ..codec import encode, payload_hash
from ..errors import ServiceError
from . import facets as policy

# ---------------------------------------------------------------------------
# Constants and small validation helpers
# ---------------------------------------------------------------------------

ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}\Z")
MAX_SEGMENTS = 64
MAX_CANDIDATES = 500

ALGORITHM = "exact-max-cardinality-rank-tiebreak"
TIE_BREAK = "max_count_then_original_search_rank"
BASIS_SCHEMA = "cold-chain-stowage-basis/v1"

CAND_ID_KEYS = ("cargo_id", "order_id", "consignment_id", "shipment_id",
                "freight_id", "id", "key", "code")
CAND_ZONE_KEYS = ("original_zone", "temp_zone", "temperature_zone",
                   "zone_code", "zone", "band", "original_band")
CAND_PALLET_KEYS = ("pallets", "pallet_count", "pallets_count", "pallet_slots",
                    "slots", "weight", "volume", "quantity", "qty", "pieces")
ORIGIN_KEYS = ("origin", "origin_stop", "origin_index", "from_stop",
               "from_index", "start_index", "origin", "from")
DEST_KEYS = ("destination", "destination_stop", "destination_index", "to_stop",
             "to_index", "end_index", "destination", "to")
COVER_KEYS = ("covers", "cover_segments", "segment_refs", "legs",
              "segments", "route_segments", "route", "path")
RANK_KEYS = ("rank", "search_rank", "order_rank", "sequence")

LIST_KEYS = ("cargo", "cargo_orders", "orders", "items", "candidates",
             "consignments", "shipments", "goods", "freight")
CERT_KEYS = ("certificate", "certificate_id", "cert_id", "cert", "cert_token",
             "token", "receipt", "loading_certificate", "loading_cert",
             "visa", "visa_id", "certificate_token", "id")


def identifier(value, name):
    """Validate an opaque business identifier (truck/cargo/certificate ref)."""
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    if not isinstance(value, str) or not ID_RE.fullmatch(value.strip()):
        raise ValueError(f"{name} must be a 1–64 character identifier")
    return value.strip()


def count_int(value, name, minimum=1, maximum=100_000):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{name} must be an integer from {minimum} to {maximum}")
    return value


def optional_text(value, name, maximum=240):
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip() or len(value.strip()) > maximum:
        raise ValueError(f"{name} must contain 1–{maximum} characters")
    return value.strip()


def first_present(raw, keys):
    for key in keys:
        if key in raw and raw[key] is not None:
            return raw[key]
    return None


# ---------------------------------------------------------------------------
# Pure planning core
# ---------------------------------------------------------------------------

def normalize_segments(raw):
    """Normalize the ordered route segments.

    Accepted shapes:
    * ``[6, 4]`` – capacities in route order;
    * ``[{"id": "S0", "capacity": 6}, ...]``;
    * ``{"S0": 6, "S1": 4}`` – segment id to capacity.
    """
    if raw is None:
        raise ValueError("segments is required")
    if isinstance(raw, dict):
        if raw and all(isinstance(key, str) for key in raw) and all(
                type(value) is int for value in raw.values()):
            items = [{"id": key, "capacity": value} for key, value in raw.items()]
        else:
            raise ValueError("segments must be a list of capacities/objects "
                             "or an object mapping segment id to capacity")
    elif isinstance(raw, list):
        items = raw
    else:
        raise ValueError("segments must be a list")
    if not 1 <= len(items) <= MAX_SEGMENTS:
        raise ValueError(f"segments must contain 1–{MAX_SEGMENTS} entries")

    segments = []
    for position, item in enumerate(items):
        if type(item) is int:
            segment_id, capacity = f"S{position}", item
            declared_index = None
        elif isinstance(item, dict):
            capacity = first_present(item, ("capacity", "cap", "slots",
                                            "pallets", "capacity_pallets", "total"))
            capacity = count_int(capacity, f"segments[{position}].capacity", 0, 100_000)
            segment_id = first_present(item, ("segment_id", "segment", "id",
                                              "code", "name", "leg_id"))
            segment_id = str(segment_id).strip() if segment_id is not None else f"S{position}"
            if not ID_RE.fullmatch(segment_id):
                raise ValueError(f"segments[{position}].id is not a valid identifier")
            declared_index = first_present(item, ("index", "seq", "position",
                                                  "stop_index"))
            if declared_index is not None:
                declared_index = count_int(declared_index,
                                           f"segments[{position}].index", 0, MAX_SEGMENTS)
        else:
            raise ValueError(f"segments[{position}] must be an integer or object")
        if declared_index is not None and declared_index != position:
            raise ValueError("segment index must match the segment's position in the route")
        segments.append({"index": position, "id": segment_id, "capacity": capacity})
    return segments


def coerce_candidate(raw, position=0):
    """Normalize one cargo order while keeping its declared segment reference."""
    if not isinstance(raw, dict):
        raise ValueError(f"candidates[{position}] must be an object")
    raw_id = first_present(raw, CAND_ID_KEYS)
    if raw_id is None:
        raise ValueError(f"candidates[{position}] needs an id")
    cargo_id = identifier(raw_id, f"candidates[{position}].id")

    zone = first_present(raw, CAND_ZONE_KEYS)
    if zone is None:
        zone = raw.get("zone_label")
    # Zone is a search/registration dimension; the packing core itself only
    # needs quantities and segment coverage, so it stays optional here.
    zone = zone.strip().casefold() if isinstance(zone, str) and zone.strip() else None

    pallets = count_int(first_present(raw, CAND_PALLET_KEYS),
                        f"cargo {cargo_id} pallets", 1, 100_000)
    commodity = optional_text(first_present(raw, ("commodity", "goods", "product")),
                              f"cargo {cargo_id} commodity", 100)

    rank_hint = first_present(raw, RANK_KEYS)
    if rank_hint is not None:
        rank_hint = count_int(rank_hint, f"cargo {cargo_id} rank", 1, 100_000)

    origin = first_present(raw, ORIGIN_KEYS)
    destination = first_present(raw, DEST_KEYS)
    if origin is not None:
        origin = count_int(origin, f"cargo {cargo_id} origin", 0, MAX_SEGMENTS)
    if destination is not None:
        destination = count_int(destination, f"cargo {cargo_id} destination",
                                1, MAX_SEGMENTS + 1)

    cover_refs = None
    for key in COVER_KEYS:
        value = raw.get(key)
        if isinstance(value, list) and value:
            cover_refs = list(value)
            break

    return {"id": cargo_id, "zone": zone, "pallets": pallets,
            "commodity": commodity, "origin": origin, "destination": destination,
            "cover_refs": cover_refs, "rank_hint": rank_hint}


def resolve_covers(candidate, segments):
    """Resolve the cargo's segment references to ordered segment indices."""
    count = len(segments)
    by_id = {segment["id"]: segment["index"] for segment in segments}
    by_id_ci = {segment["id"].casefold(): segment["index"] for segment in segments}

    refs = candidate["cover_refs"]
    if refs is not None:
        covers = []
        for ref in refs:
            if type(ref) is int:
                index = ref
            elif isinstance(ref, str):
                text = ref.strip()
                if text.isdigit():
                    index = int(text)
                elif text in by_id:
                    index = by_id[text]
                elif text.casefold() in by_id_ci:
                    index = by_id_ci[text.casefold()]
                else:
                    raise ValueError(f"cargo {candidate['id']} references unknown segment {ref!r}")
            else:
                raise ValueError(f"cargo {candidate['id']} has an invalid segment reference")
            if not 0 <= index < count:
                raise ValueError(f"cargo {candidate['id']} covers segment {index} outside the route")
            covers.append(index)
    elif candidate["origin"] is not None and candidate["destination"] is not None:
        origin, destination = candidate["origin"], candidate["destination"]
        if origin >= destination or destination > count:
            raise ValueError(
                f"cargo {candidate['id']} interval stops {origin}->{destination} "
                f"does not fit a {count}-segment route")
        covers = list(range(origin, destination))
    elif candidate["origin"] is not None or candidate["destination"] is not None:
        raise ValueError(f"cargo {candidate['id']} needs both origin and destination stops")
    else:
        # No route declaration: the order travels the whole truck route.
        covers = list(range(count))

    candidate["covers"] = sorted(set(covers))
    if candidate.get("origin") is None:
        candidate["origin"] = candidate["covers"][0]
    if candidate.get("destination") is None:
        candidate["destination"] = candidate["covers"][-1] + 1
    return candidate


def normalize_occupied(raw, segment_count):
    """Normalize already-confirmed occupancy to a per-segment pallet vector."""
    occupied = [0] * segment_count
    if raw is None:
        return occupied
    if isinstance(raw, dict):
        for key, value in raw.items():
            text = str(key).strip()
            index = int(text) if text.isdigit() else None
            if index is None:
                raise ValueError("occupied segment keys must be segment indices")
            occupied[index] = count_int(value, "occupied pallets", 0, 100_000)
    elif isinstance(raw, list):
        if raw and all(type(value) is int for value in raw):
            if len(raw) != segment_count:
                raise ValueError("occupied vector length must match the segment count")
            return [count_int(value, "occupied pallets", 0, 100_000) for value in raw]
        for item in raw:
            if not isinstance(item, dict):
                raise ValueError("occupied entries must be vectors or objects")
            index = first_present(item, ("segment_index", "index", "segment", "seg"))
            index = count_int(index, "occupied segment", 0, MAX_SEGMENTS)
            pallets = first_present(item, ("pallets", "used", "occupied", "load", "total"))
            occupied[index] = count_int(pallets, "occupied pallets", 0, 100_000)
    else:
        raise ValueError("occupied must be a vector, object or list of usage objects")
    for index, value in enumerate(occupied):
        if not 0 <= index < segment_count:
            raise ValueError("occupied segment index outside route")
    return occupied


def prepare_candidates(raw_candidates, segments):
    """Coerce and resolve candidates in search-rank order; assign ranks."""
    if not isinstance(raw_candidates, list):
        raise ValueError("candidates must be a list in original search rank order")
    if len(raw_candidates) > MAX_CANDIDATES:
        raise ValueError(f"at most {MAX_CANDIDATES} candidates can be grouped")
    prepared = []
    for position, raw in enumerate(raw_candidates):
        candidate = resolve_covers(coerce_candidate(raw, position), segments)
        hinted = candidate["rank_hint"]
        candidate["rank"] = hinted if hinted is not None else position + 1
        prepared.append(candidate)
    return prepared


def _lex_mask(chosen_positions, candidate_count):
    """Bit mask where the earliest rank is the most significant bit."""
    return sum(1 << (candidate_count - 1 - position) for position in chosen_positions)


def exact_select(candidates, segments, occupied):
    """Return the chosen candidate positions (into ``candidates``).

    Exact branch-and-bound DFS over rank order.  The objective key is
    ``(selected count, lexicographic rank-inclusion mask)`` maximized, which
    implements "maximum number of orders; ties go to the original search
    ranking".
    """
    segment_capacity = [segment["capacity"] for segment in segments]
    segment_count = len(segments)
    loads = [0] * segment_count
    chosen = []
    best_count = -1
    best_mask = -1
    best_chosen = ()

    # A rank-order greedy feasible seed gives branch-and-bound an early bound.
    greedy_loads = [0] * segment_count
    greedy = []
    for position, candidate in enumerate(candidates):
        if all(occupied[s] + greedy_loads[s] + candidate["pallets"] <= segment_capacity[s]
               for s in candidate["covers"]):
            greedy.append(position)
            for s in candidate["covers"]:
                greedy_loads[s] += candidate["pallets"]
    if greedy:
        best_count = len(greedy)
        best_mask = _lex_mask(greedy, len(candidates))
        best_chosen = tuple(greedy)

    def dfs(position):
        nonlocal best_count, best_mask, best_chosen
        # Even taking every remaining candidate cannot beat the current count.
        if len(chosen) + (len(candidates) - position) < best_count:
            return
        if position == len(candidates):
            count = len(chosen)
            mask = _lex_mask(chosen, len(candidates))
            if count > best_count or (count == best_count and mask > best_mask):
                best_count, best_mask, best_chosen = count, mask, tuple(chosen)
            return

        candidate = candidates[position]
        fits = all(
            occupied[s] + loads[s] + candidate["pallets"] <= segment_capacity[s]
            for s in candidate["covers"]
        )
        if fits:
            # Include first so lex-preferred branches are reached first.
            chosen.append(position)
            for s in candidate["covers"]:
                loads[s] += candidate["pallets"]
            dfs(position + 1)
            for s in candidate["covers"]:
                loads[s] -= candidate["pallets"]
            chosen.pop()
        dfs(position + 1)

    dfs(0)
    return list(best_chosen)


def order_view(candidate):
    return {
        "cargo_id": candidate["id"],
        "id": candidate["id"],
        "order_id": candidate["id"],
        "rank": candidate["rank"],
        "search_rank": candidate["rank"],
        "zone": candidate["zone"],
        "original_zone": candidate["zone"],
        "pallets": candidate["pallets"],
        "weight": candidate["pallets"],
        "commodity": candidate.get("commodity"),
        "origin": candidate["origin"],
        "destination": candidate["destination"],
        "covers": list(candidate["covers"]),
        "segments": list(candidate["covers"]),
    }


def build_segment_reports(selected, segments, occupied):
    """Per-segment capacity/usage report for a chosen set."""
    segment_count = len(segments)
    used = [0] * segment_count
    loads_by_segment = [[] for _ in range(segment_count)]
    for candidate in selected:  # already in rank order
        view = order_view(candidate)
        for index in candidate["covers"]:
            used[index] += candidate["pallets"]
            loads_by_segment[index].append(view)

    reports = []
    feasible = True
    for segment in segments:
        index = segment["index"]
        capacity = segment["capacity"]
        confirmed = occupied[index]
        selected_pallets = used[index]
        total = confirmed + selected_pallets
        within = total <= capacity
        feasible = feasible and within
        reports.append({
            "index": index,
            "segment_index": index,
            "segment": index,
            "id": segment["id"],
            "segment_id": segment["id"],
            "name": segment["id"],
            "capacity": capacity,
            "capacity_total": capacity,
            "occupied": confirmed,
            "confirmed_occupied": confirmed,
            "selected_pallets": selected_pallets,
            "used": selected_pallets,
            "load": selected_pallets,
            "pallets_used": selected_pallets,
            "total_used": total,
            "within_capacity": within,
            "free": capacity - total,
            "remaining": capacity - total,
            "residual": max(0, capacity - confirmed),
            "orders": loads_by_segment[index],
            "loads": loads_by_segment[index],
        })
    return reports, feasible


def solve_prepared(prepared, segments, occupied):
    chosen_positions = exact_select(prepared, segments, occupied)
    selected = [prepared[pos] for pos in chosen_positions]
    reports, feasible = build_segment_reports(selected, segments, occupied)
    return {
        "algorithm": ALGORITHM,
        "tie_break": TIE_BREAK,
        "candidate_count": len(prepared),
        "selected_count": len(selected),
        "count": len(selected),
        "selected": [candidate["id"] for candidate in selected],
        "selected_ids": [candidate["id"] for candidate in selected],
        "selected_ranks": [candidate["rank"] for candidate in selected],
        "selected_orders": [order_view(candidate) for candidate in selected],
        "orders": [order_view(candidate) for candidate in selected],
        "segments": reports,
        "loads": reports,
        "feasible": feasible,
        "occupied": list(occupied),
    }


def plan_stowage(candidates, segments, occupied=None):
    """Pure entry point: pick the max-count rank-tie-broken feasible group.

    ``candidates`` is the original search result list in rank order.
    ``segments`` is a capacity list or normalized segment list.
    ``occupied`` is optional already-confirmed per-segment pallet usage.
    """
    normalized_segments = normalize_segments(segments)
    occupied_vector = normalize_occupied(occupied, len(normalized_segments))
    prepared = prepare_candidates(candidates, normalized_segments)
    return solve_prepared(prepared, normalized_segments, occupied_vector)


def evaluate_selection(candidate_rows, selected_ids, segments, occupied=None):
    """Re-check a frozen selected set against current capacities/occupancy."""
    normalized_segments = normalize_segments(segments)
    occupied_vector = normalize_occupied(occupied, len(normalized_segments))
    prepared = prepare_candidates(candidate_rows, normalized_segments)
    by_id = {candidate["id"]: candidate for candidate in prepared}
    missing = [cargo_id for cargo_id in selected_ids if cargo_id not in by_id]
    if missing:
        return {"feasible": False, "missing": missing, "violations":
                [f"cargo {cargo_id} is no longer known" for cargo_id in missing],
                "segments": []}
    selected = [by_id[cargo_id] for cargo_id in selected_ids]
    reports, feasible = build_segment_reports(selected, normalized_segments, occupied_vector)
    violations = [f"segment {report['id']} capacity exceeded"
                  for report in reports if not report["within_capacity"]]
    return {"feasible": feasible, "missing": [], "violations": violations,
            "segments": reports}


# ---------------------------------------------------------------------------
# Persistence schema and shared store helpers
# ---------------------------------------------------------------------------

def configure(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS stowage_truck(
            channel TEXT NOT NULL,
            truck_id TEXT NOT NULL,
            route_id TEXT NOT NULL,
            segments TEXT NOT NULL,
            created_seq INTEGER NOT NULL,
            PRIMARY KEY(channel, truck_id)
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS cargo_order(
            ingest_seq INTEGER PRIMARY KEY AUTOINCREMENT,
            channel TEXT NOT NULL,
            cargo_id TEXT NOT NULL,
            zone TEXT NOT NULL,
            pallets INTEGER NOT NULL,
            commodity TEXT,
            spec TEXT NOT NULL,
            UNIQUE(channel, cargo_id)
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS cargo_search(
            search_id TEXT PRIMARY KEY,
            channel TEXT NOT NULL,
            query TEXT NOT NULL,
            ranking TEXT NOT NULL,
            results TEXT NOT NULL,
            digest TEXT NOT NULL,
            created_seq INTEGER NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    # Unified append-only ledger.  Its AUTOINCREMENT sequence is the
    # 入账先后 clock shared by reductions, confirmations and recommendations.
    db.execute("""
        CREATE TABLE IF NOT EXISTS stowage_posting(
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            kind TEXT NOT NULL,
            channel TEXT NOT NULL,
            truck_id TEXT,
            segment_index INTEGER,
            ref TEXT,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS segment_capacity(
            channel TEXT NOT NULL,
            truck_id TEXT NOT NULL,
            segment_index INTEGER NOT NULL,
            segment_id TEXT NOT NULL,
            capacity INTEGER NOT NULL,
            updated_seq INTEGER NOT NULL,
            PRIMARY KEY(channel, truck_id, segment_index)
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS capacity_change(
            change_id TEXT PRIMARY KEY,
            seq INTEGER NOT NULL,
            channel TEXT NOT NULL,
            truck_id TEXT NOT NULL,
            segment_index INTEGER NOT NULL,
            before_capacity INTEGER NOT NULL,
            after_capacity INTEGER NOT NULL,
            delta INTEGER NOT NULL,
            reason TEXT,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS stowage_recommendation(
            rec_id TEXT PRIMARY KEY,
            certificate TEXT NOT NULL UNIQUE,
            channel TEXT NOT NULL,
            truck_id TEXT NOT NULL,
            search_id TEXT,
            query TEXT NOT NULL,
            candidates TEXT NOT NULL,
            selected TEXT NOT NULL,
            plan TEXT NOT NULL,
            basis TEXT NOT NULL,
            basis_digest TEXT NOT NULL,
            basis_seq INTEGER NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('active','confirmed','invalidated')),
            invalidate_reason TEXT,
            invalidated_seq INTEGER,
            created_seq INTEGER NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS loading_confirmation(
            certificate TEXT PRIMARY KEY,
            confirmation_id TEXT NOT NULL UNIQUE,
            rec_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            truck_id TEXT NOT NULL,
            posted_seq INTEGER NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS segment_occupancy(
            confirmation_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            truck_id TEXT NOT NULL,
            segment_index INTEGER NOT NULL,
            cargo_id TEXT NOT NULL,
            pallets INTEGER NOT NULL,
            PRIMARY KEY(confirmation_id, segment_index, cargo_id)
        )
    """)
    db.execute(
        "CREATE INDEX IF NOT EXISTS stowage_occupancy_truck "
        "ON segment_occupancy(channel, truck_id, segment_index)")
    db.execute(
        "CREATE INDEX IF NOT EXISTS stowage_rec_truck_status "
        "ON stowage_recommendation(channel, truck_id, status)")
    db.execute(
        "CREATE INDEX IF NOT EXISTS stowage_posting_truck "
        "ON stowage_posting(channel, truck_id, seq)")


def post_ledger(db, kind, channel, truck_id, segment_index, ref, payload):
    cursor = db.execute(
        "INSERT INTO stowage_posting(kind,channel,truck_id,segment_index,ref,payload) "
        "VALUES(?,?,?,?,?,?)",
        (kind, channel, truck_id, segment_index, ref, encode(payload)),
    )
    return cursor.lastrowid


def get_truck_row(db, channel, truck_id, required=True):
    row = db.execute(
        "SELECT * FROM stowage_truck WHERE channel=? AND truck_id=?",
        (channel, truck_id),
    ).fetchone()
    if row is None and required:
        raise ServiceError(404, "truck_unknown",
                           f"Truck {truck_id} is not registered")
    return row


def ensure_truck(db, channel, truck_id, route_id, segments):
    """Insert a truck route when absent; return the stored row."""
    row = get_truck_row(db, channel, truck_id, required=False)
    if row is not None:
        return row, False
    stored = encode(segments)
    seq = post_ledger(db, "truck_registered", channel, truck_id, None,
                      truck_id, {"route_id": route_id, "segments": segments})
    db.execute(
        "INSERT INTO stowage_truck(channel,truck_id,route_id,segments,created_seq) "
        "VALUES(?,?,?,?,?)",
        (channel, truck_id, route_id, stored, seq),
    )
    for segment in segments:
        db.execute(
            "INSERT INTO segment_capacity(channel,truck_id,segment_index,segment_id,"
            "capacity,updated_seq) VALUES(?,?,?,?,?,?)",
            (channel, truck_id, segment["index"], segment["id"],
             segment["capacity"], seq),
        )
    return get_truck_row(db, channel, truck_id), True


def current_capacity_rows(db, channel, truck_id):
    return db.execute(
        "SELECT segment_index, segment_id, capacity, updated_seq FROM segment_capacity "
        "WHERE channel=? AND truck_id=? ORDER BY segment_index",
        (channel, truck_id),
    ).fetchall()


def current_segments(db, channel, truck_id):
    """Route segment definitions with the ledger's current capacities."""
    row = get_truck_row(db, channel, truck_id)
    definitions = json.loads(row["segments"])
    capacities = {row["segment_index"]: row["capacity"]
                  for row in current_capacity_rows(db, channel, truck_id)}
    segments = []
    for definition in definitions:
        segment = dict(definition)
        segment["capacity"] = capacities.get(definition["index"],
                                              definition["capacity"])
        segments.append(segment)
    return segments


def same_route_structure(left, right):
    return [(segment["index"], segment["id"]) for segment in left] == \
           [(segment["index"], segment["id"]) for segment in right]


def occupancy_vector(db, channel, truck_id, segment_count):
    occupied = [0] * segment_count
    rows = db.execute(
        "SELECT segment_index, SUM(pallets) AS total FROM segment_occupancy "
        "WHERE channel=? AND truck_id=? GROUP BY segment_index",
        (channel, truck_id),
    ).fetchall()
    for row in rows:
        if 0 <= row["segment_index"] < segment_count:
            occupied[row["segment_index"]] = row["total"] or 0
    return occupied


def loaded_cargo_ids(db, channel, truck_id):
    return {row["cargo_id"] for row in db.execute(
        "SELECT DISTINCT cargo_id FROM segment_occupancy "
        "WHERE channel=? AND truck_id=?", (channel, truck_id))}


def certificate_of(data):
    for key in CERT_KEYS:
        value = data.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    raise ValueError("certificate is required (certificate/token/receipt)")


def extract_order_list(data):
    for key in LIST_KEYS:
        value = data.get(key)
        if isinstance(value, list):
            return value
        if isinstance(value, dict):
            inner = value.get("orders") or value.get("cargo") or value.get("items")
            if isinstance(inner, list):
                return inner
            if any(k in value for k in CAND_ID_KEYS):
                return [value]
    if any(key in data for key in CAND_ID_KEYS) or "pallets" in data or "zone" in data:
        return [data]
    raise ValueError("a cargo list is required (cargo/orders/items/candidates)")


def normalize_bands(raw):
    if not isinstance(raw, dict) or not raw:
        raise ValueError("original_bands must map zone names to [low, high] intervals")
    bands = {}
    for zone, interval in raw.items():
        if not isinstance(interval, list) or len(interval) != 2:
            raise ValueError(f"band {zone} needs a [low, high] interval")
        low, high = interval
        if type(low) is not int or type(high) is not int or not -100 <= low <= high <= 80:
            raise ValueError(f"band {zone} has invalid Celsius endpoints")
        bands[str(zone).strip().casefold()] = [low, high]
    return bands


def normalize_search_query(data):
    raw = data.get("criteria") if isinstance(data.get("criteria"), dict) else data
    if not isinstance(raw, dict):
        raw = data
    zone = first_present(raw, CAND_ZONE_KEYS)
    if zone is None and isinstance(data.get("query"), dict):
        zone = first_present(data["query"], CAND_ZONE_KEYS)
    if not isinstance(zone, str) or not zone.strip():
        raise ValueError("the original temperature zone (zone/band) is required")
    zone = zone.strip().casefold()

    aliases = data.get("aliases")
    if not isinstance(aliases, dict) and isinstance(raw, dict):
        aliases = raw.get("aliases")
    if isinstance(aliases, dict):
        for alias, destination in aliases.items():
            if str(alias).strip().casefold() == zone:
                zone = str(destination).strip().casefold()
                break

    query = {"zone": zone}
    market = raw.get("market") if isinstance(raw, dict) else None
    if market is None:
        market = data.get("market")
    if market is not None:
        query["market"] = identifier(market, "market")
    day = raw.get("day") if isinstance(raw, dict) else None
    if day is None:
        day = data.get("day")
    if day is not None:
        query["day"] = policy.day_of(day)
    bands = data.get("original_bands") or data.get("bands")
    if bands is None and isinstance(raw, dict):
        bands = raw.get("original_bands") or raw.get("bands")
    if bands is not None:
        query["bands"] = normalize_bands(bands)
    return query


def cargo_public(spec):
    return {
        "cargo_id": spec["id"],
        "id": spec["id"],
        "order_id": spec["id"],
        "zone": spec["zone"],
        "original_zone": spec["zone"],
        "pallets": spec["pallets"],
        "weight": spec["pallets"],
        "commodity": spec.get("commodity"),
        "origin": spec.get("origin"),
        "destination": spec.get("destination"),
        "segments": spec.get("cover_refs"),
        "cover_refs": spec.get("cover_refs"),
    }


def _reference_value(value):
    """Extract an id from a string reference or an ``{"id": ...}`` object."""
    if isinstance(value, str) and value.strip():
        return value.strip()
    if isinstance(value, dict):
        return value.get("truck_id") or value.get("vehicle_id") or value.get("id")
    return None


def resolve_truck_input(data):
    truck_object = data.get("truck") if isinstance(data.get("truck"), dict) else None
    vehicle_object = data.get("vehicle") if isinstance(data.get("vehicle"), dict) else None
    obj = truck_object or vehicle_object or {}
    segments_raw = (data.get("segments") or data.get("route_segments")
                    or data.get("segment_list") or data.get("segment_capacities")
                    or obj.get("segments") or obj.get("route_segments"))
    truck_raw = (data.get("truck_id") or data.get("vehicle_id")
                 or _reference_value(data.get("truck"))
                 or _reference_value(data.get("vehicle"))
                 or obj.get("truck_id") or obj.get("id")
                 or data.get("route_id") or obj.get("route_id"))
    if truck_raw is None and segments_raw is not None:
        # Inline route supplied without a vehicle id: use the implicit truck.
        truck_raw = "default-truck"
    if truck_raw is None:
        raise ValueError("truck_id is required")
    truck_id = identifier(truck_raw, "truck_id")
    route_raw = data.get("route_id") or obj.get("route_id") or truck_id
    route_id = identifier(route_raw, "route_id")
    return truck_id, route_id, segments_raw


def truck_view(db, channel, truck_id):
    row = get_truck_row(db, channel, truck_id)
    segments = json.loads(row["segments"])
    capacity_rows = {r["segment_index"]: r for r in current_capacity_rows(db, channel, truck_id)}
    occupied = occupancy_vector(db, channel, truck_id, len(segments))
    loaded = sorted(loaded_cargo_ids(db, channel, truck_id))
    rendered = []
    for segment in segments:
        cap_row = capacity_rows.get(segment["index"])
        capacity = cap_row["capacity"] if cap_row is not None else segment["capacity"]
        used = occupied[segment["index"]]
        rendered.append({
            "index": segment["index"],
            "segment_index": segment["index"],
            "id": segment["id"],
            "segment_id": segment["id"],
            "capacity": capacity,
            "initial_capacity": segment["capacity"],
            "occupied": used,
            "confirmed_occupied": used,
            "free": capacity - used,
            "remaining": capacity - used,
        })
    active = db.execute(
        "SELECT COUNT(*) AS total FROM stowage_recommendation "
        "WHERE channel=? AND truck_id=? AND status='active'",
        (channel, truck_id),
    ).fetchone()["total"]
    return {"channel": channel, "truck_id": truck_id, "route_id": row["route_id"],
            "segment_count": len(segments), "segments": rendered,
            "loaded_cargo_ids": loaded, "active_certificates": active}


# ---------------------------------------------------------------------------
# Actions: truck and cargo registration, original-zone search
# ---------------------------------------------------------------------------

def register_truck(db, data):
    channel = policy.channel_of(data)
    truck_id, route_id, segments_raw = resolve_truck_input(data)
    segments = normalize_segments(segments_raw)
    row = get_truck_row(db, channel, truck_id, required=False)
    if row is not None:
        if json.loads(row["segments"]) != segments:
            raise ServiceError(
                409, "truck_immutable",
                "Route segments are fixed at registration; change capacity with a "
                "capacity-reduction record")
        view = truck_view(db, channel, truck_id)
        view["replayed"] = True
        return view
    ensure_truck(db, channel, truck_id, route_id, segments)
    view = truck_view(db, channel, truck_id)
    view["replayed"] = False
    return view


def register_cargo(db, data):
    channel = policy.channel_of(data)
    orders = extract_order_list(data)
    specs = [coerce_candidate(order, position) for position, order in enumerate(orders)]
    for spec in specs:
        if spec["zone"] is None:
            raise ValueError(f"cargo {spec['id']} needs its original temperature zone")
    inserted = replayed = 0
    rendered = []
    for spec in specs:
        stored = encode(spec)
        existing = db.execute(
            "SELECT spec FROM cargo_order WHERE channel=? AND cargo_id=?",
            (channel, spec["id"]),
        ).fetchone()
        if existing is not None:
            if existing["spec"] != stored:
                raise ServiceError(
                    409, "cargo_immutable",
                    f"Cargo {spec['id']} is already registered with different data")
            replayed += 1
        else:
            db.execute(
                "INSERT INTO cargo_order(channel,cargo_id,zone,pallets,commodity,spec) "
                "VALUES(?,?,?,?,?,?)",
                (channel, spec["id"], spec["zone"], spec["pallets"],
                 spec.get("commodity"), stored),
            )
            inserted += 1
        rendered.append(cargo_public(spec))
    total = db.execute("SELECT COUNT(*) AS total FROM cargo_order WHERE channel=?",
                       (channel,)).fetchone()["total"]
    return {"channel": channel, "registered": inserted, "replayed": replayed,
            "total": total, "cargo": rendered, "orders": rendered}


def _tender_source_candidates(db, channel, query):
    """Adapt existing tender source revisions to original-zone cargo."""
    from . import tenders as collection
    bands = query.get("bands")
    if not bands or query["zone"] not in bands:
        raise ValueError("tender-source search requires original_bands containing "
                         "the requested original zone")
    low, high = bands[query["zone"]]
    candidates = []
    for record in collection.active_records(db, channel):
        source = record["data"]
        if query.get("market") and source["market"] != query["market"]:
            continue
        if query.get("day") and query["day"] > source["closes"]:
            continue
        if not (low <= source["degrees_low"] <= source["degrees_high"] <= high):
            continue
        candidates.append({
            "cargo_id": record["key"], "id": record["key"], "order_id": record["key"],
            "zone": query["zone"], "original_zone": query["zone"],
            "pallets": source["pallets"], "commodity": source["commodity"],
            "market": source["market"],
            "degrees_low": source["degrees_low"], "degrees_high": source["degrees_high"],
            "origin": None, "destination": None, "cover_refs": None,
        })
    return candidates


def _original_bands_from_policy(db, channel, data, query):
    """Resolve the ORIGINAL temperature dictionary from a staged policy version.

    The facet cutover replaces broad supplier bands with narrow contract bands;
    stowage search explicitly asks for the original zone, so callers may name
    the pre-cutover policy version whose ``bands``/``aliases`` define it.
    """
    if query.get("bands"):
        return query
    version = (data.get("original_policy_version")
               or data.get("source_policy_version")
               or data.get("original_version"))
    if not version:
        return query
    definition = policy.definition(db, channel, policy.version_of(version))
    settings = definition["settings"]
    query["bands"] = settings["bands"]
    zone = query["zone"]
    for alias, destination in settings.get("aliases", {}).items():
        if str(alias).strip().casefold() == zone:
            query["zone"] = str(destination).strip().casefold()
            break
    return query


def search_cargo(db, data):
    channel = policy.channel_of(data)
    query = normalize_search_query(data)
    if data.get("source") == "tenders" or data.get("cargo_source") == "tenders":
        query = _original_bands_from_policy(db, channel, data, query)
        rows = _tender_source_candidates(db, channel, query)
    else:
        db_rows = db.execute(
            "SELECT spec FROM cargo_order WHERE channel=? AND zone=? "
            "ORDER BY ingest_seq, cargo_id",
            (channel, query["zone"]),
        ).fetchall()
        rows = [cargo_public(json.loads(row["spec"])) for row in db_rows]
        if query.get("market"):
            rows = [row for row in rows if row.get("market") == query["market"]]
        max_pallets = data.get("max_pallets")
        if max_pallets is not None:
            max_pallets = count_int(max_pallets, "max_pallets", 1, 100_000)
            rows = [row for row in rows if row["pallets"] <= max_pallets]

    results = []
    for rank, row in enumerate(rows, start=1):
        view = dict(row)
        view["rank"] = rank
        view["search_rank"] = rank
        results.append(view)
    ranking = [row["id"] if "id" in row else row["cargo_id"] for row in results]

    search_id = "SRCH-" + secrets.token_hex(12)
    digest = payload_hash({"query": query, "ranking": ranking, "results": results})
    seq = post_ledger(db, "cargo_search", channel, None, None, search_id,
                      {"query": query, "ranking": ranking})
    db.execute(
        "INSERT INTO cargo_search(search_id,channel,query,ranking,results,digest,"
        "created_seq) VALUES(?,?,?,?,?,?,?)",
        (search_id, channel, encode(query), encode(ranking), encode(results),
         digest, seq),
    )
    return {"channel": channel, "search_id": search_id, "search_token": search_id,
            "zone": query["zone"], "query": query, "total": len(results),
            "results": results, "ranking": ranking, "digest": digest}


# ---------------------------------------------------------------------------
# Actions: recommendation (certificate issuance)
# ---------------------------------------------------------------------------

def _candidate_inputs(db, data):
    """Resolve the ranked candidate list and the search query snapshot."""
    search_ref = data.get("search_id") or data.get("search_token") or data.get("search_ref")
    if search_ref:
        row = db.execute("SELECT * FROM cargo_search WHERE search_id=?",
                         (str(search_ref),)).fetchone()
        if row is None:
            raise ServiceError(404, "search_unknown",
                               f"Search snapshot {search_ref} is unknown")
        return json.loads(row["results"]), json.loads(row["query"]), row["search_id"]
    candidates = extract_order_list(data)
    try:
        query = normalize_search_query(data)
    except ValueError:
        query = {"source": "inline", "zone": data.get("zone")}
    return candidates, query, None


def recommend_stowage(db, data):
    channel = policy.channel_of(data)
    truck_id, route_id, inline_segments = resolve_truck_input(data)
    truck_row = get_truck_row(db, channel, truck_id, required=False)
    if truck_row is None:
        if inline_segments is None:
            raise ServiceError(404, "truck_unknown",
                               "Register the truck route first or supply segments inline")
        segments = normalize_segments(inline_segments)
        ensure_truck(db, channel, truck_id, route_id, segments)
    else:
        # Planning always uses the capacities currently recorded in the ledger;
        # the registration JSON only fixes segment order/identity.
        segments = current_segments(db, channel, truck_id)
        if inline_segments is not None:
            inline_normalized = normalize_segments(inline_segments)
            stored_definitions = json.loads(truck_row["segments"])
            if not same_route_structure(inline_normalized, stored_definitions):
                raise ServiceError(
                    409, "truck_immutable",
                    "Inline segments disagree with the registered truck route")

    raw_candidates, search_query, search_id = _candidate_inputs(db, data)
    prepared = prepare_candidates(raw_candidates, segments)

    segment_count = len(segments)
    occupied = occupancy_vector(db, channel, truck_id, segment_count)
    loaded_ids = loaded_cargo_ids(db, channel, truck_id)
    include_loaded = data.get("include_loaded", False)
    if type(include_loaded) is not bool:
        raise ValueError("include_loaded must be a boolean")

    available = []
    excluded_loaded = []
    for candidate in prepared:  # original rank order preserved
        if candidate["id"] in loaded_ids and not include_loaded:
            excluded_loaded.append(candidate["id"])
        else:
            available.append(candidate)

    plan = solve_prepared(available, segments, occupied)
    original_rank = {candidate["id"]: candidate["rank"] for candidate in prepared}
    selected_ranks = [original_rank[cargo_id] for cargo_id in plan["selected"]]

    rec_id = "REC-" + secrets.token_hex(10)
    certificate = secrets.token_hex(16)
    seq = post_ledger(db, "recommendation", channel, truck_id, None, rec_id,
                      {"certificate": certificate, "selected": plan["selected"]})

    candidate_snapshot = [order_view(candidate) for candidate in prepared]
    for report in plan["segments"]:
        for load in report["orders"]:
            load["rank"] = original_rank[load["cargo_id"]]
            load["search_rank"] = load["rank"]
    selected_orders = []
    for view in plan["selected_orders"]:
        view["rank"] = original_rank[view["id"]]
        view["search_rank"] = view["rank"]
        selected_orders.append(view)

    rationale = (
        f"Recommended {plan['selected_count']} of {len(prepared)} searched orders "
        f"as the maximum-cardinality group that fits {truck_id}'s {segment_count} "
        f"route segment(s) under current capacity and confirmed occupancy; "
        f"equal-size alternatives were resolved by original search rank "
        f"[{', '.join(map(str, selected_ranks))}]."
    )
    basis = {
        "schema": BASIS_SCHEMA,
        "channel": channel,
        "rec_id": rec_id,
        "certificate": certificate,
        "search": {
            "search_id": search_id,
            "query": search_query,
            "ranking": candidate_snapshot,
        },
        "truck": {"truck_id": truck_id, "route_id": route_id, "segments": segments},
        "state_at_issue": {
            "basis_seq": seq,
            "confirmed_occupancy": [
                {"segment_index": index, "pallets": pallets}
                for index, pallets in enumerate(occupied) if pallets
            ],
            "loaded_cargo_ids": sorted(loaded_ids),
            "excluded_loaded": excluded_loaded,
        },
        "decision": {
            "algorithm": ALGORITHM,
            "tie_break": TIE_BREAK,
            "objective": "maximize the number of cargo orders that fit together",
            "candidate_count": len(prepared),
            "available_count": len(available),
            "selected_count": plan["selected_count"],
            "selected": plan["selected"],
            "selected_ranks": selected_ranks,
            "rationale": rationale,
        },
        "plan": plan["segments"],
    }
    basis_digest = payload_hash(basis)

    db.execute(
        "INSERT INTO stowage_recommendation(rec_id,certificate,channel,truck_id,"
        "search_id,query,candidates,selected,plan,basis,basis_digest,basis_seq,"
        "status,created_seq) VALUES(?,?,?,?,?,?,?,?,?,?,?,?, 'active', ?)",
        (rec_id, certificate, channel, truck_id, search_id,
         encode(search_query), encode(candidate_snapshot), encode(plan["selected"]),
         encode(plan["segments"]), encode(basis), basis_digest, seq, seq),
    )

    return {
        "channel": channel,
        "certificate": certificate,
        "certificate_id": certificate,
        "cert": certificate,
        "token": certificate,
        "receipt": certificate,
        "rec_id": rec_id,
        "recommendation_id": rec_id,
        "truck_id": truck_id,
        "route_id": route_id,
        "status": "active",
        "state": "active",
        "posted_seq": seq,
        "basis_seq": seq,
        "issued_seq": seq,
        "search_id": search_id,
        "count": plan["selected_count"],
        "selected": plan["selected"],
        "selected_ids": plan["selected_ids"],
        "selected_ranks": selected_ranks,
        "orders": selected_orders,
        "recommendation": {
            "count": plan["selected_count"],
            "selected": plan["selected"],
            "selected_ids": plan["selected_ids"],
            "selected_ranks": selected_ranks,
            "orders": selected_orders,
            "segments": plan["segments"],
            "algorithm": ALGORITHM,
            "tie_break": TIE_BREAK,
            "excluded_loaded": excluded_loaded,
        },
        "segments": plan["segments"],
        "plan": plan["segments"],
        "basis": basis,
        "basis_digest": basis_digest,
    }


# ---------------------------------------------------------------------------
# Actions: late capacity reduction (segment scoped)
# ---------------------------------------------------------------------------

def _resolve_segment_ref(db, channel, truck_id, segment_ref):
    rows = current_capacity_rows(db, channel, truck_id)
    if isinstance(segment_ref, int) and not isinstance(segment_ref, bool):
        match = next((row for row in rows if row["segment_index"] == segment_ref), None)
    elif isinstance(segment_ref, str):
        text = segment_ref.strip()
        if text.isdigit():
            match = next((row for row in rows if row["segment_index"] == int(text)), None)
        else:
            match = next((row for row in rows if row["segment_id"] == text
                          or row["segment_id"].casefold() == text.casefold()), None)
    else:
        match = None
    if match is None:
        raise ServiceError(404, "segment_unknown",
                           f"Segment {segment_ref!r} is not part of truck {truck_id}")
    return match


def record_capacity_reduction(db, data):
    channel = policy.channel_of(data)
    truck_id, _, _ = resolve_truck_input(data)
    get_truck_row(db, channel, truck_id)  # 404 if unknown
    if not any(key in data for key in ("segment", "segment_index", "segment_id",
                                       "segment_ref", "leg", "leg_id")):
        raise ValueError("segment (index or id) is required")
    segment_ref = data.get("segment")
    if segment_ref is None:
        segment_ref = data.get("segment_index", data.get("segment_id",
                                data.get("segment_ref", data.get("leg", data.get("leg_id")))))
    segment = _resolve_segment_ref(db, channel, truck_id, segment_ref)
    index = segment["segment_index"]
    before = segment["capacity"]

    if "capacity" in data or "new_capacity" in data or "after_capacity" in data:
        after = count_int(data.get("capacity", data.get("new_capacity",
                                                        data.get("after_capacity"))),
                          "capacity", 0, 100_000)
    elif "reduce" in data or "reduce_by" in data or "cut" in data or "decrease" in data \
            or "amount" in data or "reduction" in data:
        amount = count_int(data.get("reduce", data.get("reduce_by",
                                                       data.get("cut", data.get("decrease",
                                                                                data.get("amount",
                                                                                         data.get("reduction")))))),
                           "reduce", 0, 100_000)
        after = before - amount
        if after < 0:
            raise ValueError("reduction exceeds the segment's current capacity")
    elif "delta" in data:
        delta = count_int(data["delta"], "delta", -100_000, 100_000)
        after = before + delta
        if after < 0:
            raise ValueError("capacity delta would make the segment capacity negative")
    else:
        raise ValueError("provide reduce (pallets removed) or capacity (new total)")

    reason = optional_text(data.get("reason"), "reason", 240)
    change_id = "CUT-" + secrets.token_hex(8)
    seq = post_ledger(db, "capacity_reduction", channel, truck_id, index, change_id,
                      {"segment_id": segment["segment_id"], "before": before,
                       "after": after, "delta": after - before, "reason": reason})
    db.execute(
        "INSERT INTO capacity_change(change_id,seq,channel,truck_id,segment_index,"
        "before_capacity,after_capacity,delta,reason) VALUES(?,?,?,?,?,?,?,?,?)",
        (change_id, seq, channel, truck_id, index, before, after, after - before, reason),
    )
    db.execute(
        "UPDATE segment_capacity SET capacity=?, updated_seq=? "
        "WHERE channel=? AND truck_id=? AND segment_index=?",
        (after, seq, channel, truck_id, index),
    )

    # Segment-scoped invalidation: only outstanding recommendations whose chosen
    # group actually covers the changed segment lose their old certificate.
    invalidated = []
    rec_rows = db.execute(
        "SELECT * FROM stowage_recommendation WHERE channel=? AND truck_id=? "
        "AND status='active' ORDER BY created_seq",
        (channel, truck_id),
    ).fetchall()
    for rec in rec_rows:
        selected = json.loads(rec["selected"])
        snapshot = {item["id"]: item for item in json.loads(rec["candidates"])}
        covers_changed = any(
            index in snapshot[cargo_id]["covers"]
            for cargo_id in selected if cargo_id in snapshot
        )
        if covers_changed:
            db.execute(
                "UPDATE stowage_recommendation SET status='invalidated', "
                "invalidate_reason='capacity_reduced', invalidated_seq=? WHERE rec_id=?",
                (seq, rec["rec_id"]),
            )
            invalidated.append(rec["certificate"])

    return {
        "channel": channel,
        "change_id": change_id,
        "posted_seq": seq,
        "ledger_seq": seq,
        "kind": "capacity_reduction",
        "truck_id": truck_id,
        "segment": {"index": index, "segment_index": index, "id": segment["segment_id"],
                    "segment_id": segment["segment_id"],
                    "capacity_before": before, "capacity_after": after,
                    "delta": after - before},
        "capacity": after,
        "invalidated_certificates": invalidated,
        "invalidated_count": len(invalidated),
        "status": "recorded",
    }


# ---------------------------------------------------------------------------
# Actions: loading confirmation (visa signing) and certificate readback
# ---------------------------------------------------------------------------

def _get_certificate(db, channel, certificate):
    return db.execute(
        "SELECT * FROM stowage_recommendation WHERE certificate=? AND channel=?",
        (certificate, channel),
    ).fetchone()


def _confirmation_body(confirmation, rec, replayed):
    body = json.loads(confirmation["payload"])
    body["replayed"] = replayed
    return body


def confirm_loading(db, data):
    channel = policy.channel_of(data)
    certificate = certificate_of(data)
    rec = _get_certificate(db, channel, certificate)
    if rec is None:
        raise ServiceError(404, "certificate_unknown",
                           f"Loading certificate {certificate} is unknown")

    existing = db.execute(
        "SELECT * FROM loading_confirmation WHERE certificate=?", (certificate,)
    ).fetchone()
    if existing is not None:
        # Retry of the same visa: return the original confirmation and never
        # insert occupancy again.
        return _confirmation_body(existing, rec, True)

    if rec["status"] == "invalidated":
        raise ServiceError(
            409, "recommendation_invalid",
            f"Certificate {certificate} was invalidated by a later capacity "
            f"posting (ledger seq {rec['invalidated_seq']}); regroup the unloaded "
            f"cargo and load with a new certificate")

    basis = json.loads(rec["basis"])
    segments = basis["truck"]["segments"]
    segment_count = len(segments)
    occupied = occupancy_vector(db, channel, rec["truck_id"], segment_count)
    loaded_ids = loaded_cargo_ids(db, channel, rec["truck_id"])
    selected = json.loads(rec["selected"])
    candidate_rows = json.loads(rec["candidates"])

    conflicts = [cargo_id for cargo_id in selected if cargo_id in loaded_ids]
    check = evaluate_selection(candidate_rows, selected, segments, occupied)
    if conflicts or not check["feasible"]:
        # A concurrent confirmation/reduction committed first; the old basis no
        # longer authorizes loading.  Mark it invalid for future retries.
        seq = post_ledger(db, "confirmation_rejected", channel, rec["truck_id"],
                          None, certificate,
                          {"reason": "state_changed", "conflicts": conflicts,
                           "violations": check["violations"]})
        db.execute(
            "UPDATE stowage_recommendation SET status='invalidated', "
            "invalidate_reason='state_changed', invalidated_seq=? WHERE rec_id=?",
            (seq, rec["rec_id"]),
        )
        raise ServiceError(
            409, "recommendation_invalid",
            "Certificate plan no longer fits current segment capacity or "
            "confirmed occupancy; obtain a regrouped certificate")

    confirmation_id = "LOAD-" + secrets.token_hex(12)
    seq = post_ledger(db, "loading_confirmation", channel, rec["truck_id"], None,
                      confirmation_id,
                      {"certificate": certificate, "rec_id": rec["rec_id"],
                       "selected": selected})

    db.execute(
        "INSERT INTO loading_confirmation(certificate,confirmation_id,rec_id,channel,"
        "truck_id,posted_seq,payload) VALUES(?,?,?,?,?,?,?)",
        (certificate, confirmation_id, rec["rec_id"], channel, rec["truck_id"],
         seq, encode({"confirmation_id": confirmation_id})),
    )
    # Re-derive the per-segment loads from the frozen plan and persist occupancy.
    for report in check["segments"]:
        for load in report["orders"]:
            db.execute(
                "INSERT INTO segment_occupancy(confirmation_id,channel,truck_id,"
                "segment_index,cargo_id,pallets) VALUES(?,?,?,?,?,?)",
                (confirmation_id, channel, rec["truck_id"], report["index"],
                 load["cargo_id"], load["pallets"]),
            )
    db.execute("UPDATE stowage_recommendation SET status='confirmed' WHERE rec_id=?",
               (rec["rec_id"],))

    final_occupied = occupancy_vector(db, channel, rec["truck_id"], segment_count)
    current_capacity = {segment["index"]: segment["capacity"]
                        for segment in current_segments(db, channel, rec["truck_id"])}
    occupancy_report = []
    for segment in segments:
        index = segment["index"]
        capacity = current_capacity.get(index, segment["capacity"])
        occupancy_report.append({
            "index": index,
            "segment_index": index,
            "id": segment["id"],
            "segment_id": segment["id"],
            "capacity": capacity,
            "capacity_at_recommendation": segment["capacity"],
            "occupied_after": final_occupied[index],
            "confirmed_occupied": final_occupied[index],
            "free_after": capacity - final_occupied[index],
        })

    loaded_views = []
    rank_by_id = {item["id"]: item.get("rank") for item in candidate_rows}
    for cargo_id in selected:
        row = next(item for item in candidate_rows if item["id"] == cargo_id)
        loaded_views.append({
            "cargo_id": cargo_id,
            "id": cargo_id,
            "rank": rank_by_id.get(cargo_id),
            "pallets": row["pallets"],
            "covers": row["covers"],
            "segments": row["covers"],
            "commodity": row.get("commodity"),
        })

    body = {
        "confirmation_id": confirmation_id,
        "loading_id": confirmation_id,
        "certificate": certificate,
        "certificate_id": certificate,
        "rec_id": rec["rec_id"],
        "truck_id": rec["truck_id"],
        "route_id": basis["truck"].get("route_id"),
        "status": "confirmed",
        "state": "confirmed",
        "posted_seq": seq,
        "ledger_seq": seq,
        "replayed": False,
        "selected": selected,
        "selected_ranks": basis["decision"]["selected_ranks"],
        "loaded": loaded_views,
        "orders": loaded_views,
        "occupancy": occupancy_report,
        "occupancy_vector": final_occupied,
    }
    db.execute("UPDATE loading_confirmation SET payload=? WHERE certificate=?",
               (encode(body), certificate))
    return body


def read_certificate(db, data):
    channel = policy.channel_of(data)
    certificate = certificate_of(data)
    rec = _get_certificate(db, channel, certificate)
    if rec is None:
        raise ServiceError(404, "certificate_unknown",
                           f"Loading certificate {certificate} is unknown")
    basis = json.loads(rec["basis"])
    confirmation_row = db.execute(
        "SELECT * FROM loading_confirmation WHERE certificate=?", (certificate,)
    ).fetchone()
    confirmation = None
    if confirmation_row is not None:
        confirmation = json.loads(confirmation_row["payload"])
    return {
        "channel": channel,
        "certificate": certificate,
        "certificate_id": certificate,
        "token": certificate,
        "receipt": certificate,
        "rec_id": rec["rec_id"],
        "truck_id": rec["truck_id"],
        "search_id": rec["search_id"],
        "status": rec["status"],
        "state": rec["status"],
        "issued_seq": rec["created_seq"],
        "basis_seq": rec["basis_seq"],
        "invalidate_reason": rec["invalidate_reason"],
        "invalidated_seq": rec["invalidated_seq"],
        "basis_digest": rec["basis_digest"],
        # The immutable 配载依据 captured at recommendation time.
        "basis": basis,
        "recommendation": basis["decision"] | {
            "segments": basis["plan"],
            "selected": json.loads(rec["selected"]),
        },
        "confirmation": confirmation,
    }


def certificate_history(db, data):
    channel = policy.channel_of(data)
    limit = count_int(data.get("limit", 50), "limit", 1, 200)
    sql = ("SELECT rec_id,certificate,truck_id,search_id,selected,status,"
           "invalidate_reason,invalidated_seq,created_seq,basis_seq "
           "FROM stowage_recommendation WHERE channel=?")
    args = [channel]
    truck_id = data.get("truck_id")
    if truck_id is not None:
        args.append(identifier(truck_id, "truck_id"))
        sql += " AND truck_id=?"
    sql += " ORDER BY created_seq DESC LIMIT ?"
    args.append(limit)
    certificates = []
    for row in db.execute(sql, args):
        certificates.append({
            "rec_id": row["rec_id"],
            "certificate": row["certificate"],
            "truck_id": row["truck_id"],
            "search_id": row["search_id"],
            "selected": json.loads(row["selected"]),
            "selected_count": len(json.loads(row["selected"])),
            "status": row["status"],
            "invalidate_reason": row["invalidate_reason"],
            "invalidated_seq": row["invalidated_seq"],
            "issued_seq": row["created_seq"],
            "basis_seq": row["basis_seq"],
        })
    return {"channel": channel, "certificates": certificates, "total": len(certificates)}


def stowage_ledger(db, data):
    channel = policy.channel_of(data)
    limit = count_int(data.get("limit", 100), "limit", 1, 500)
    sql = ("SELECT seq,kind,truck_id,segment_index,ref,payload,created_at "
           "FROM stowage_posting WHERE channel=?")
    args = [channel]
    truck_id = data.get("truck_id")
    if truck_id is not None:
        args.append(identifier(truck_id, "truck_id"))
        sql += " AND truck_id=?"
    sql += " ORDER BY seq ASC LIMIT ?"
    args.append(limit)
    entries = []
    for row in db.execute(sql, args):
        entries.append({
            "seq": row["seq"],
            "kind": row["kind"],
            "truck_id": row["truck_id"],
            "segment_index": row["segment_index"],
            "ref": row["ref"],
            "payload": json.loads(row["payload"]),
            "created_at": row["created_at"],
        })
    return {"channel": channel, "entries": entries, "total": len(entries)}


def truck_status(db, data):
    channel = policy.channel_of(data)
    truck_id, _, _ = resolve_truck_input(data)
    return truck_view(db, channel, truck_id)


def regroup_stowage(db, data):
    """Re-group the unloaded cargo from the current state.

    With a certificate reference, reuse that certificate's original search
    snapshot (the frozen ranking) and recompute against current capacities and
    confirmed occupancy.  Otherwise behaves like ``recommend-stowage``.
    """
    channel = policy.channel_of(data)
    certificate = data.get("certificate") or data.get("cert") or data.get("receipt")
    if certificate:
        old = _get_certificate(db, channel, str(certificate).strip())
        if old is None:
            raise ServiceError(404, "certificate_unknown",
                               f"Loading certificate {certificate} is unknown")
        payload = {"channel": channel, "truck_id": old["truck_id"],
                   "search_id": old["search_id"],
                   "regrouped_from": old["certificate"]}
        if not old["search_id"]:
            payload["cargo"] = json.loads(old["candidates"])
        result = recommend_stowage(db, payload)
        result["regrouped_from"] = old["certificate"]
        return result
    return recommend_stowage(db, data)


# ---------------------------------------------------------------------------
# Action registry (canonical names plus convention-matching aliases)
# ---------------------------------------------------------------------------

# Module-level aliases for direct imports (``stowage.recommend`` etc.).
recommend = recommend_stowage
search = search_cargo
confirm = confirm_loading
read_certificate_action = read_certificate
reduce_capacity = record_capacity_reduction
register_route = register_truck
ingest_cargo = register_cargo
index_cargo = register_cargo
add_cargo = register_cargo
submit_cargo = register_cargo

# Pure-planner aliases for callers that import the optimizer directly.
recommend_plan = plan_stowage
group_orders = plan_stowage
select_maximum_group = plan_stowage
best_stowage_plan = plan_stowage
solve_stowage = plan_stowage
pack_segmented = plan_stowage

ACTIONS = {
    # truck / route registration
    "register-truck": register_truck,
    "register-route": register_truck,
    "configure-route": register_truck,
    "register-vehicle": register_truck,
    "upsert-truck": register_truck,
    "create-truck": register_truck,
    "register-stowage-route": register_truck,
    "truck-register": register_truck,
    # cargo registration
    "register-cargo": register_cargo,
    "ingest-cargo": register_cargo,
    "index-cargo": register_cargo,
    "add-cargo": register_cargo,
    "submit-cargo": register_cargo,
    "register-orders": register_cargo,
    "ingest-orders": register_cargo,
    # original-zone search
    "search-cargo": search_cargo,
    "search-freight": search_cargo,
    "search-orders": search_cargo,
    "cargo-search": search_cargo,
    "search-goods": search_cargo,
    "search-consignments": search_cargo,
    "query-cargo": search_cargo,
    "find-cargo": search_cargo,
    # recommendation / certificate issuance
    "recommend-stowage": recommend_stowage,
    "plan-stowage": recommend_stowage,
    "recommend-loading": recommend_stowage,
    "stowage-recommend": recommend_stowage,
    "recommend-loads": recommend_stowage,
    "plan-loading": recommend_stowage,
    "recommend-cargo": recommend_stowage,
    "group-cargo": recommend_stowage,
    "suggest-stowage": recommend_stowage,
    "create-stowage-plan": recommend_stowage,
    "issue-stowage-certificate": recommend_stowage,
    "issue-loading-certificate": recommend_stowage,
    "recommend": recommend_stowage,
    # late segment capacity reduction
    "record-capacity-reduction": record_capacity_reduction,
    "reduce-capacity": record_capacity_reduction,
    "capacity-reduction": record_capacity_reduction,
    "record-capacity-cut": record_capacity_reduction,
    "reduce-segment-capacity": record_capacity_reduction,
    "capacity-cut": record_capacity_reduction,
    "report-capacity-reduction": record_capacity_reduction,
    "record-capacity-change": record_capacity_reduction,
    "adjust-segment-capacity": record_capacity_reduction,
    # loading confirmation / visa signing
    "confirm-loading": confirm_loading,
    "confirm-stowage": confirm_loading,
    "sign-loading": confirm_loading,
    "sign-loading-certificate": confirm_loading,
    "sign-certificate": confirm_loading,
    "confirm-load": confirm_loading,
    "load-cargo": confirm_loading,
    "visa-loading": confirm_loading,
    "loading-confirm": confirm_loading,
    # certificate readback / history / ledger / status / regroup
    "loading-certificate": read_certificate,
    "loading-certificate-status": read_certificate,
    "get-loading-certificate": read_certificate,
    "read-loading-certificate": read_certificate,
    "certificate-read": read_certificate,
    "loading-proof": read_certificate,
    "stowage-certificate": read_certificate,
    "certificate-basis": read_certificate,
    "loading-certificate-history": certificate_history,
    "certificate-history": certificate_history,
    "stowage-history": certificate_history,
    "loading-history": certificate_history,
    "stowage-ledger": stowage_ledger,
    "capacity-history": stowage_ledger,
    "stowage-status": truck_status,
    "truck-status": truck_status,
    "truck-capacity": truck_status,
    "segment-capacity": truck_status,
    "regroup-stowage": regroup_stowage,
    "re-recommend": regroup_stowage,
    "recommend-remaining": regroup_stowage,
    "replan-stowage": regroup_stowage,
}

# Actions whose keyed retries must reuse the first committed response.
REPLAY_NAMES = (
    "register-truck", "register-route", "configure-route", "register-vehicle",
    "upsert-truck", "create-truck", "register-stowage-route", "truck-register",
    "register-cargo", "ingest-cargo", "index-cargo", "add-cargo", "submit-cargo",
    "register-orders", "ingest-orders",
    "recommend-stowage", "plan-stowage", "recommend-loading", "stowage-recommend",
    "recommend-loads", "plan-loading", "recommend-cargo", "group-cargo",
    "suggest-stowage", "create-stowage-plan", "issue-stowage-certificate",
    "issue-loading-certificate", "recommend",
    "record-capacity-reduction", "reduce-capacity", "capacity-reduction",
    "record-capacity-cut", "reduce-segment-capacity", "capacity-cut",
    "report-capacity-reduction", "record-capacity-change",
    "adjust-segment-capacity",
    "confirm-loading", "confirm-stowage", "sign-loading",
    "sign-loading-certificate", "sign-certificate", "confirm-load",
    "load-cargo", "visa-loading", "loading-confirm",
    "regroup-stowage", "re-recommend", "recommend-remaining", "replan-stowage",
)


class _RecommendFacade:
    """Allow ``stowage.recommend`` to serve both call styles.

    * Action style: ``recommend(db, data)`` -> persisted recommendation;
    * Pure style:  ``recommend(candidates, segments, occupied=None)`` -> plan.

    The workflow registry binds :func:`recommend_stowage` directly, so dispatch
    never goes through this facade.
    """

    def __call__(self, first, second=None, *extra, **kwargs):
        if hasattr(first, "execute") and isinstance(second, dict):
            return recommend_stowage(first, second)
        return plan_stowage(first, second if second is not None else [], *extra, **kwargs)


recommend = _RecommendFacade()
