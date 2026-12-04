"""Atomic, receipt-sticky bucket quota plans for one layer.

The existing registry stores immutable experiment revisions and contiguous
slot windows.  This module adds the operator-facing *quota repacking* layer:

* a batch proposes exact bucket counts for several experiments in one layer;
* buckets already present in a routing receipt keep their original owner,
  including receipts whose owner was blank/holdout;
* unreceipted buckets are the free pool and may be split among experiments;
* experiments whose markets intersect must not share a bucket; experiments
  with disjoint markets may reuse the same coordinate (the same rule as the
  registry's non-overlapping-market tests);
* a valid candidate is published as one immutable plan version and becomes the
  routing scheme for new decisions;
* an infeasible batch writes no plan/state change and the current scheme is
  retained.

All public handlers run inside the caller's SQLite write transaction (the
HTTP/CLI ``Application`` opens ``BEGIN IMMEDIATE``), so quota changes and
routing batches are linearized by commit order.  Historical decisions remain
immutable and are replayed by event id.
"""
from collections import defaultdict
import json
import uuid

from ..codec import payload_hash
from .registry import CELLS, encode, integer, journey, key


ALGORITHM = "sticky-bucket-batch-v1"
MAX_TARGETS = 32
MAX_PLAN_ID = 120


def configure(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS rail_quota_plans(
            plan_id TEXT PRIMARY KEY,
            journey TEXT NOT NULL REFERENCES rail_journeys(journey),
            layer TEXT NOT NULL,
            version INTEGER NOT NULL,
            batch_id TEXT,
            algorithm TEXT NOT NULL,
            request TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(journey, layer, version),
            UNIQUE(batch_id)
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS rail_quota_state(
            journey TEXT NOT NULL REFERENCES rail_journeys(journey),
            layer TEXT NOT NULL,
            active_plan_id TEXT NOT NULL REFERENCES rail_quota_plans(plan_id),
            version INTEGER NOT NULL,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(journey, layer)
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS rail_quota_assignments(
            plan_id TEXT NOT NULL REFERENCES rail_quota_plans(plan_id),
            journey TEXT NOT NULL REFERENCES rail_journeys(journey),
            layer TEXT NOT NULL,
            experiment TEXT NOT NULL,
            revision INTEGER NOT NULL,
            bucket INTEGER NOT NULL CHECK(bucket >= 0 AND bucket < 10000),
            PRIMARY KEY(plan_id, experiment, bucket)
        )
    """)
    db.execute("""
        CREATE INDEX IF NOT EXISTS rail_quota_assignments_lookup
        ON rail_quota_assignments(journey, layer, bucket)
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS rail_quota_batch_receipts(
            batch_id TEXT PRIMARY KEY,
            journey TEXT NOT NULL,
            layer TEXT NOT NULL,
            digest TEXT NOT NULL,
            response TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)


# ---------------------------------------------------------------------------
# Input normalization
# ---------------------------------------------------------------------------

def _optional_key(value, name):
    if value is None:
        return None
    return key(value, name)


def _count(value, name, minimum=0, maximum=CELLS):
    if value is None:
        return None
    return integer(value, name, minimum, maximum)


def _bucket_list(value):
    if value is None:
        return None
    if not isinstance(value, list) or not value:
        raise ValueError("bucket list must contain one or more integers")
    result = set()
    for item in value:
        bucket = integer(item, "bucket", 0, CELLS - 1)
        if bucket in result:
            raise ValueError("Bucket identifiers must be unique")
        result.add(bucket)
    return result


def _range_list(value):
    if value is None:
        return None
    if not isinstance(value, list) or not value:
        raise ValueError("ranges must contain one or more [start, end) pairs")
    result = set()
    for item in value:
        if isinstance(item, dict):
            start = integer(item.get("start", item.get("slot_start")), "range start", 0, CELLS - 1)
            end = integer(item.get("end", item.get("slot_end")), "range end", start + 1, CELLS)
        elif isinstance(item, (list, tuple)) and len(item) == 2:
            start = integer(item[0], "range start", 0, CELLS - 1)
            end = integer(item[1], "range end", start + 1, CELLS)
        else:
            raise ValueError("Each range must be [start, end)")
        if end <= start or end > CELLS:
            raise ValueError("Range must be left-closed and right-open within 0..10000")
        for bucket in range(start, end):
            if bucket in result:
                raise ValueError("Ranges must not overlap")
            result.add(bucket)
    return result


def _first_int(item, fields):
    for field in fields:
        if field in item and item[field] is not None:
            return item[field]
    return None


def _target_from_object(item):
    if isinstance(item, str):
        return {"experiment": key(item, "experiment"), "quota": None, "buckets": None}
    if not isinstance(item, dict):
        raise ValueError("Each quota target must be an object or experiment code")
    name = key(
        item.get("experiment") or item.get("experiment_name") or item.get("name")
        or item.get("id") or item.get("experiment_id"),
        "experiment",
    )
    quota_value = _first_int(item, (
        "quota", "bucket_count", "buckets_count", "count", "target_quota", "bucket_quota",
    ))
    quota = _count(quota_value, "quota")
    buckets = _bucket_list(item.get("buckets", item.get("bucket_ids")))
    ranges = _range_list(item.get("ranges", item.get("bucket_ranges", item.get("slots"))))
    if buckets is None:
        buckets = ranges
    elif ranges is not None and buckets != ranges:
        raise ValueError(f"Explicit buckets and ranges disagree for {name}")
    if quota is None and buckets is not None:
        quota = len(buckets)
    if quota is None:
        raise ValueError(f"Quota for experiment {name} must be an integer bucket count")
    if buckets is not None and quota != len(buckets):
        raise ValueError(f"Quota {quota} does not match {len(buckets)} explicit buckets for {name}")
    markets = item.get("markets")
    if markets is not None:
        if not isinstance(markets, list) or not markets:
            raise ValueError(f"Markets for {name} must be a non-empty list")
        markets = sorted(key(market, "market") for market in markets)
    return {"experiment": name, "quota": quota, "buckets": buckets, "markets": markets}


def normalize_request(db, data):
    journey_id = key(data.get("journey"), "journey")
    journey(db, journey_id)
    layer = key(data.get("layer"), "layer")

    raw = None
    for field in ("quotas", "quota_targets", "quota_requests", "layer_quotas",
                  "targets", "assignments", "quota_assignments", "allocations",
                  "bucket_allocations", "bucket_quotas", "experiments", "items", "requests"):
        if field in data and data[field] is not None:
            raw = data[field]
            break
    if raw is None:
        # A compact {"experiment-a": 123, "experiment-b": 456} form.
        mapping = {k: v for k, v in data.items()
                   if k not in {"journey", "layer", "plan_id", "quota_plan_id",
                                "allocation_plan_id", "batch_id", "adjustment_id",
                                "quota_batch_id", "idempotency_key", "dry_run", "preview",
                                "strict", "include_buckets", "algorithm"}}
        if mapping and all(isinstance(v, int) and not isinstance(v, bool) for v in mapping.values()):
            raw = mapping
    if raw is None:
        raise ValueError("Provide quotas as a mapping or a list of experiment quota objects")

    if isinstance(raw, dict):
        targets = []
        for name, value in raw.items():
            if isinstance(value, dict):
                targets.append(_target_from_object({"experiment": name, **value}))
            else:
                targets.append(_target_from_object({"experiment": name, "quota": value}))
    elif isinstance(raw, list):
        targets = [_target_from_object(item) for item in raw]
    else:
        raise ValueError("Quotas must be a mapping or list")

    if not 1 <= len(targets) <= MAX_TARGETS:
        raise ValueError(f"Provide between one and {MAX_TARGETS} quota targets")
    names = [target["experiment"] for target in targets]
    if len(set(names)) != len(names):
        raise ValueError("Each experiment may appear only once in a quota batch")

    batch_id = _optional_key(
        data.get("batch_id", data.get("quota_batch_id", data.get("adjustment_id",
                     data.get("idempotency_key")))),
        "batch_id",
    )
    plan_id = _optional_key(
        data.get("plan_id", data.get("quota_plan_id", data.get("allocation_plan_id"))),
        "plan_id",
    )
    if plan_id and len(plan_id) > MAX_PLAN_ID:
        raise ValueError(f"plan_id must be at most {MAX_PLAN_ID} characters")
    return {
        "journey": journey_id,
        "layer": layer,
        "targets": targets,
        "batch_id": batch_id,
        "plan_id": plan_id,
        "dry_run": bool(data.get("dry_run", data.get("preview", False))),
        "strict": bool(data.get("strict", False)),
        "include_buckets": bool(data.get("include_buckets", True)),
        "digest": payload_hash(data),
    }


# ---------------------------------------------------------------------------
# State and history-derived pins
# ---------------------------------------------------------------------------

def active_map(db, journey_id, layer):
    result = {}
    for row in registry_active(db, journey_id):
        if row["layer"] == layer:
            result[row["experiment"]] = row
    return result


def registry_active(db, journey_id):
    from . import registry
    return registry.active(db, journey_id)


def current_state(db, journey_id, layer):
    return db.execute("""
        SELECT * FROM rail_quota_state WHERE journey=? AND layer=?
    """, (journey_id, layer)).fetchone()


def get_plan_row(db, plan_id):
    return db.execute("SELECT * FROM rail_quota_plans WHERE plan_id=?", (plan_id,)).fetchone()


def plan_assignments(db, plan_id):
    rows = db.execute("""
        SELECT * FROM rail_quota_assignments WHERE plan_id=? ORDER BY experiment, bucket
    """, (plan_id,)).fetchall()
    grouped = defaultdict(list)
    revisions = {}
    for row in rows:
        grouped[row["experiment"]].append(row["bucket"])
        revisions[row["experiment"]] = row["revision"]
    return grouped, revisions


def history_pins(db, journey_id, layer):
    """Return receipt pins in one layer.

    Experiment receipts pin ``(experiment, bucket)`` because one experiment's
    bucket set is shared by all markets it covers.  Blank receipts are pinned
    per market: a holdout bucket in market ``m`` cannot later be assigned to
    any experiment covering ``m``.
    """
    experiment_pins = defaultdict(set)
    blank_pins = defaultdict(set)
    receipt_count = 0
    receipt_buckets = set()
    rows = db.execute("""
        SELECT market, snapshot FROM rail_decisions
        WHERE journey=? AND layer=? ORDER BY seq
    """, (journey_id, layer)).fetchall()
    for row in rows:
        try:
            decision = json.loads(row["snapshot"])
        except (TypeError, json.JSONDecodeError):
            continue
        bucket = decision.get("layer_bucket")
        if type(bucket) is not int or not 0 <= bucket < CELLS:
            continue
        receipt_count += 1
        receipt_buckets.add(bucket)
        experiment = decision.get("experiment")
        if isinstance(experiment, str) and experiment:
            experiment_pins[experiment].add(bucket)
        else:
            blank_pins[row["market"]].add(bucket)
    return {
        "experiment_pins": dict(experiment_pins),
        "blank_pins": {market: set(buckets) for market, buckets in blank_pins.items()},
        "receipt_count": receipt_count,
        "receipt_buckets": receipt_buckets,
    }


def legacy_sets(active):
    return {
        name: set(range(row["slot_start"], row["slot_end"]))
        for name, row in active.items()
    }


def compressed_ranges(buckets):
    ordered = sorted(buckets)
    if not ordered:
        return []
    ranges = []
    start = previous = ordered[0]
    for bucket in ordered[1:]:
        if bucket == previous + 1:
            previous = bucket
            continue
        ranges.append([start, previous + 1])
        start = previous = bucket
    ranges.append([start, previous + 1])
    return ranges


def bitset(values):
    mask = 0
    for value in values:
        mask |= 1 << value
    return mask


def bits(mask):
    result = set()
    while mask:
        low = mask & -mask
        result.add(low.bit_length() - 1)
        mask -= low
    return result


# ---------------------------------------------------------------------------
# Planner
# ---------------------------------------------------------------------------

class QuotaInfeasible(ValueError):
    def __init__(self, reason, code="quota_plan_infeasible", details=None):
        super().__init__(reason)
        self.reason = reason
        self.code = code
        self.details = details or {}


def _conflict_graph(names, active):
    conflicts = {name: set() for name in names}
    market_groups = defaultdict(list)
    for name in names:
        for market in active[name]["markets"]:
            market_groups[market].append(name)
    for market, members in market_groups.items():
        for i, left in enumerate(members):
            for right in members[i + 1:]:
                conflicts[left].add(right)
                conflicts[right].add(left)
    return conflicts, dict(market_groups)


def _greedy_solve(names, quotas, initial, forbidden_masks, conflicts, strategy):
    """Construct one valid assignment with deterministic greedy packing.

    The unit-at-a-time MRV packing is O(total quota * experiments * big-int
    operations).  Buckets may be reused by experiments that do not share a
    market; conflict neighbours are excluded while a set is built.
    """
    sets = {name: set(initial.get(name, ())) for name in names}
    masks = {name: bitset(sets[name]) for name in names}
    need = {name: quotas[name] - len(sets[name]) for name in names}
    if any(value < 0 for value in need.values()):
        return None

    order_mode, bucket_mode = strategy
    remaining_units = sum(need.values())
    for _ in range(remaining_units):
        available = {}
        for name in names:
            if need[name] <= 0:
                continue
            mask = ((1 << CELLS) - 1) & ~forbidden_masks[name] & ~masks[name]
            for neighbour in conflicts[name]:
                mask &= ~masks[neighbour]
            available[name] = mask
            if mask.bit_count() < need[name]:
                return None

        if order_mode == "mrv":
            chosen = min(
                available,
                key=lambda name: (available[name].bit_count() - need[name],
                                  -need[name], name),
            )
        else:
            chosen = next(name for name in names if name in available)

        mask = available[chosen]
        if bucket_mode == "low":
            bucket = (mask & -mask).bit_length() - 1
        elif bucket_mode == "high":
            bucket = mask.bit_length() - 1
        else:
            # Deterministic stride order, used only as a fallback packing.
            found = None
            for offset in range(CELLS):
                bucket = (offset * 7919 + 17) % CELLS
                if (mask >> bucket) & 1:
                    found = bucket
                    break
            if found is None:
                return None
            bucket = found

        sets[chosen].add(bucket)
        masks[chosen] |= 1 << bucket
        need[chosen] -= 1

    if any(need.values()):
        return None
    return sets


def validate_solution(names, sets, quotas, forbidden, conflicts):
    for name in names:
        if len(sets[name]) != quotas[name]:
            return f"quota count mismatch for {name}"
        if sets[name] & forbidden[name]:
            return f"blank receipt bucket was assigned to {name}"
    for left in names:
        for right in conflicts[left]:
            if left < right and sets[left] & sets[right]:
                return f"same-market experiments {left} and {right} share a bucket"
    return None


def plan_candidate(db, request):
    """Return a fully validated candidate plan without persisting it."""
    journey_id = request["journey"]
    layer = request["layer"]
    active = active_map(db, journey_id, layer)
    requested = {item["experiment"]: item for item in request["targets"]}
    unknown = sorted(set(requested) - set(active))
    if unknown:
        raise ValueError(f"Quota target is not an active experiment in layer {layer}: {', '.join(unknown)}")

    pins = history_pins(db, journey_id, layer)
    state = current_state(db, journey_id, layer)
    current_grouped = {}
    current_revisions = {}
    previous_plan_id = None
    previous_version = 0
    if state is not None:
        previous_plan_id = state["active_plan_id"]
        previous_version = state["version"]
        current_grouped, current_revisions = plan_assignments(db, previous_plan_id)

    names = sorted(active)
    quotas = {}
    explicit = {}
    for name in names:
        if name in requested:
            item = requested[name]
            quotas[name] = item["quota"]
            if item["buckets"] is not None:
                explicit[name] = set(item["buckets"])
        elif name in current_grouped:
            quotas[name] = len(current_grouped[name])
        else:
            quotas[name] = active[name]["slot_end"] - active[name]["slot_start"]

    conflicts, market_groups = _conflict_graph(names, active)

    # Market-level capacity includes buckets frozen by blank receipts.
    for market, members in market_groups.items():
        frozen_blank = len(pins["blank_pins"].get(market, set()))
        total = sum(quotas[name] for name in members)
        if total > CELLS - frozen_blank:
            raise QuotaInfeasible(
                f"Market {market} cannot fit quotas {total} buckets after {frozen_blank} "
                "blank receipt bucket(s); the previous scheme is retained",
                details={"market": market, "requested_total": total,
                         "blank_pinned": frozen_blank, "capacity": CELLS - frozen_blank},
            )

    forbidden = {}
    initial = {}
    for name in names:
        markets = active[name]["markets"]
        forbidden_set = set()
        for market in markets:
            forbidden_set |= pins["blank_pins"].get(market, set())
        forbidden[name] = bitset(forbidden_set)

        if name in explicit:
            initial[name] = set(explicit[name])
        elif name in requested:
            # Only receipted buckets are sticky for a changed batch.  All
            # other current buckets are free unless they are explicit input.
            initial[name] = set(pins["experiment_pins"].get(name, ()))
        elif name in current_grouped:
            initial[name] = set(current_grouped[name]) | set(pins["experiment_pins"].get(name, ()))
        else:
            initial[name] = legacy_sets(active)[name] | set(pins["experiment_pins"].get(name, ()))

        if len(initial[name]) > quotas[name]:
            raise QuotaInfeasible(
                f"Experiment {name} has {len(initial[name])} receipt/locked bucket(s) "
                f"but new quota is {quotas[name]}; the previous scheme is retained",
                details={"experiment": name, "locked_buckets": len(initial[name]),
                         "quota": quotas[name]},
            )
        if initial[name] & bits(forbidden[name]):
            raise QuotaInfeasible(
                f"A receipt for {name} conflicts with a preserved blank bucket; "
                "the previous scheme is retained",
                details={"experiment": name},
            )

    for left in names:
        for right in conflicts[left]:
            if left < right and initial[left] & initial[right]:
                raise QuotaInfeasible(
                    f"Receipt/locked buckets force overlapping ownership between "
                    f"{left} and {right}; the previous scheme is retained",
                    details={"experiments": [left, right]},
                )

    solutions = []
    explicit_names = set(explicit)
    if explicit_names:
        candidate = {name: set(value) for name, value in initial.items()}
        error = validate_solution(names, candidate, quotas,
                                 {name: bits(forbidden[name]) for name in names}, conflicts)
        if error is None:
            solutions.append(candidate)
        else:
            raise QuotaInfeasible(error + "; the previous scheme is retained")

    strategies = [("name", "low"), ("name", "high"), ("mrv", "low"), ("mrv", "high")]
    for strategy in strategies:
        candidate = _greedy_solve(names, quotas, initial, forbidden, conflicts, strategy)
        if candidate is None:
            continue
        error = validate_solution(
            names, candidate, quotas,
            {name: bits(mask) for name, mask in forbidden.items()}, conflicts,
        )
        if error is None:
            solutions.append(candidate)
            break

    if not solutions:
        raise QuotaInfeasible(
            "No bucket arrangement satisfies sticky receipts, market exclusivity and all "
            "new quotas; the whole batch is retained on the previous scheme",
            details={"journey": journey_id, "layer": layer, "quotas": quotas},
        )

    assignment_sets = solutions[0]
    assignments = []
    for name in names:
        buckets = assignment_sets[name]
        pinned = sorted(buckets & pins["experiment_pins"].get(name, set()))
        assignments.append({
            "experiment": name,
            "revision": active[name]["revision"],
            "quota": quotas[name],
            "requested": name in requested,
            "pinned_bucket_count": len(pinned),
            "pinned_buckets": pinned,
            "buckets": sorted(buckets),
            "ranges": compressed_ranges(buckets),
        })

    return {
        "journey": journey_id,
        "layer": layer,
        "active_experiments": names,
        "assignments": assignments,
        "quotas": dict(quotas),
        "pins": {
            "receipt_count": pins["receipt_count"],
            "receipt_bucket_count": len(pins["receipt_buckets"]),
            "experiment_pins": {k: sorted(v) for k, v in pins["experiment_pins"].items()},
            "blank_pins": {k: sorted(v) for k, v in pins["blank_pins"].items()},
        },
        "previous_plan_id": previous_plan_id,
        "previous_version": previous_version,
    }


def plan_view(db, plan_id, include_buckets=True):
    row = get_plan_row(db, plan_id)
    if row is None:
        raise ValueError("Unknown quota plan")
    grouped, revisions = plan_assignments(db, plan_id)
    active = active_map(db, row["journey"], row["layer"])
    pins = history_pins(db, row["journey"], row["layer"])
    assignments = []
    for name in sorted(grouped):
        buckets = set(grouped[name])
        pinned = sorted(buckets & pins["experiment_pins"].get(name, set()))
        assignments.append({
            "experiment": name,
            "revision": revisions[name],
            "active_revision": active.get(name, {}).get("revision"),
            "quota": len(buckets),
            "pinned_bucket_count": len(pinned),
            "pinned_buckets": pinned,
            "buckets": sorted(buckets) if include_buckets else None,
            "ranges": compressed_ranges(buckets),
        })
    state = current_state(db, row["journey"], row["layer"])
    return {
        "journey": row["journey"],
        "layer": row["layer"],
        "plan_id": plan_id,
        "version": row["version"],
        "batch_id": row["batch_id"],
        "algorithm": row["algorithm"],
        "active": bool(state and state["active_plan_id"] == plan_id),
        "created_at": row["created_at"],
        "assignments": assignments,
        "quotas": {item["experiment"]: item["quota"] for item in assignments},
    }


def legacy_view(db, journey_id, layer):
    active = active_map(db, journey_id, layer)
    assignments = []
    for name, row in sorted(active.items()):
        buckets = set(range(row["slot_start"], row["slot_end"]))
        assignments.append({
            "experiment": name,
            "revision": row["revision"],
            "active_revision": row["revision"],
            "quota": len(buckets),
            "buckets": sorted(buckets),
            "ranges": [[row["slot_start"], row["slot_end"]]],
        })
    return {
        "journey": journey_id,
        "layer": layer,
        "active": False,
        "plan_id": None,
        "version": 0,
        "algorithm": "contiguous-revision-ranges-v1",
        "assignments": assignments,
        "quotas": {item["experiment"]: item["quota"] for item in assignments},
    }


def current_view(db, journey_id, layer, include_buckets=True):
    state = current_state(db, journey_id, layer)
    if state is None:
        return legacy_view(db, journey_id, layer)
    return plan_view(db, state["active_plan_id"], include_buckets=include_buckets)


# ---------------------------------------------------------------------------
# Actions
# ---------------------------------------------------------------------------

def lookup_batch(db, batch_id):
    if not batch_id:
        return None
    row = db.execute(
        "SELECT digest, response FROM rail_quota_batch_receipts WHERE batch_id=?",
        (batch_id,),
    ).fetchone()
    if row:
        return json.loads(row["response"]), row["digest"]
    row = db.execute(
        "SELECT plan_id, request FROM rail_quota_plans WHERE batch_id=?",
        (batch_id,),
    ).fetchone()
    if row:
        stored_request = json.loads(row["request"])
        return plan_view(db, row["plan_id"]), stored_request.get("digest")
    return None


def _store_failed_batch(db, request, result):
    if not request["batch_id"]:
        return
    db.execute("""
        INSERT INTO rail_quota_batch_receipts(batch_id,journey,layer,digest,response)
        VALUES(?,?,?,?,?)
        ON CONFLICT(batch_id) DO UPDATE SET digest=excluded.digest, response=excluded.response
    """, (request["batch_id"], request["journey"], request["layer"],
          request["digest"], encode(result)))


def adjust_quotas(db, data):
    request = normalize_request(db, data)
    prior_batch = lookup_batch(db, request["batch_id"])
    if prior_batch is not None:
        prior_response, prior_digest = prior_batch
        if prior_digest is not None and prior_digest != request["digest"]:
            raise ValueError("quota batch_id was reused with different input")
        return {**prior_response, "idempotent": True, "replayed": True}

    try:
        candidate = plan_candidate(db, request)
    except QuotaInfeasible as exc:
        current = current_view(db, request["journey"], request["layer"],
                               include_buckets=request["include_buckets"])
        result = {
            "applied": False,
            "status": "retained",
            "retained": True,
            "code": exc.code,
            "reason": exc.reason,
            "details": exc.details,
            "journey": request["journey"],
            "layer": request["layer"],
            "requested_quotas": {item["experiment"]: item["quota"] for item in request["targets"]},
            "current_version": current["version"],
            "current_plan_id": current["plan_id"],
            "current": current,
        }
        _store_failed_batch(db, request, result)
        if request["strict"]:
            raise ValueError(exc.reason) from exc
        return result

    if request["dry_run"]:
        return {
            "applied": True,
            "dry_run": True,
            "status": "planned",
            "journey": request["journey"],
            "layer": request["layer"],
            "previous_plan_id": candidate["previous_plan_id"],
            "previous_version": candidate["previous_version"],
            "assignments": candidate["assignments"],
            "quotas": candidate["quotas"],
            "pins": candidate["pins"],
            "algorithm": ALGORITHM,
        }

    version_row = db.execute("""
        SELECT COALESCE(MAX(version), 0) + 1 AS version
        FROM rail_quota_plans WHERE journey=? AND layer=?
    """, (request["journey"], request["layer"])).fetchone()
    version = version_row["version"]
    plan_id = request["plan_id"] or f"quota-{request['journey']}-{request['layer']}-v{version}-{uuid.uuid4().hex[:10]}"
    stored_request = {
        "targets": request["targets"],
        "batch_id": request["batch_id"],
        "digest": request["digest"],
    }
    db.execute("""
        INSERT INTO rail_quota_plans(plan_id,journey,layer,version,batch_id,algorithm,request)
        VALUES(?,?,?,?,?,?,?)
    """, (plan_id, request["journey"], request["layer"], version,
          request["batch_id"], ALGORITHM, encode(stored_request)))
    db.executemany("""
        INSERT INTO rail_quota_assignments(plan_id,journey,layer,experiment,revision,bucket)
        VALUES(?,?,?,?,?,?)
    """, [
        (plan_id, request["journey"], request["layer"], item["experiment"],
         item["revision"], bucket)
        for item in candidate["assignments"] for bucket in item["buckets"]
    ])
    db.execute("""
        INSERT INTO rail_quota_state(journey,layer,active_plan_id,version)
        VALUES(?,?,?,?)
        ON CONFLICT(journey,layer) DO UPDATE SET
            active_plan_id=excluded.active_plan_id, version=excluded.version,
            updated_at=CURRENT_TIMESTAMP
    """, (request["journey"], request["layer"], plan_id, version))

    view = plan_view(db, plan_id, include_buckets=request["include_buckets"])
    result = {
        "applied": True,
        "status": "applied",
        "changed": True,
        "idempotent": False,
        "replayed": False,
        "previous_plan_id": candidate["previous_plan_id"],
        "previous_version": candidate["previous_version"],
        **view,
        "pins": candidate["pins"],
    }
    if request["batch_id"]:
        db.execute("""
            INSERT INTO rail_quota_batch_receipts(batch_id,journey,layer,digest,response)
            VALUES(?,?,?,?,?)
            ON CONFLICT(batch_id) DO UPDATE SET digest=excluded.digest, response=excluded.response
        """, (request["batch_id"], request["journey"], request["layer"],
              request["digest"], encode(result)))
    return result


def quota_status(db, data):
    journey_id = key(data.get("journey"), "journey")
    journey(db, journey_id)
    layer = _optional_key(data.get("layer"), "layer")
    include_buckets = bool(data.get("include_buckets", True))
    if layer is not None:
        return current_view(db, journey_id, layer, include_buckets=include_buckets)
    rows = db.execute("""
        SELECT layer FROM rail_quota_state WHERE journey=? ORDER BY layer
    """, (journey_id,)).fetchall()
    layers = [current_view(db, journey_id, row["layer"], include_buckets=include_buckets)
              for row in rows]
    active_layers = {row["layer"] for row in db.execute(
        "SELECT DISTINCT layer FROM rail_experiments WHERE journey=? AND layer IS NOT NULL",
        (journey_id,)).fetchall()}
    for layer_name in sorted(active_layers - {item["layer"] for item in layers}):
        layers.append(legacy_view(db, journey_id, layer_name))
    return {"journey": journey_id, "layers": layers, "count": len(layers)}


def quota_trace(db, data):
    event = key(data.get("event"), "event")
    from . import audit
    record = audit.lookup(db, {"event": event})
    decision = record["decision"]
    plan_id = decision.get("quota_plan_id")
    plan = plan_view(db, plan_id) if plan_id else None
    return {
        **record,
        "quota_plan": plan,
        "original_served_plan": decision["served_plan"],
        "quota_context": decision.get("quota_plan"),
    }


# ---------------------------------------------------------------------------
# Routing lookup
# ---------------------------------------------------------------------------

def match_current(db, journey_id, layer, market, bucket, plan_id=None):
    """Return the active quota assignment for one routing bucket, if any."""
    if plan_id is None:
        state = current_state(db, journey_id, layer)
        if state is None:
            return None
        plan_id = state["active_plan_id"]
    else:
        plan_row = get_plan_row(db, plan_id)
        if plan_row is None or plan_row["journey"] != journey_id or plan_row["layer"] != layer:
            raise ValueError("Unknown quota plan for this journey and layer")

    plan_row = get_plan_row(db, plan_id)
    assignment_rows = db.execute("""
        SELECT experiment, revision AS plan_revision
        FROM rail_quota_assignments
        WHERE plan_id=? AND bucket=?
    """, (plan_id, bucket)).fetchall()
    active = active_map(db, journey_id, layer)
    matches = []
    for row in assignment_rows:
        experiment = active.get(row["experiment"])
        if experiment is not None and market in experiment["markets"]:
            matches.append(experiment)
    if len(matches) > 1:
        raise ValueError("Quota allocation invariant violated for bucket")
    if not matches:
        return {"plan_id": plan_id, "version": plan_row["version"],
                "experiment": None, "bucket": bucket}
    experiment = matches[0]
    count_row = db.execute("""
        SELECT COUNT(*) AS c FROM rail_quota_assignments
        WHERE plan_id=? AND experiment=?
    """, (plan_id, experiment["experiment"])).fetchone()
    return {
        "plan_id": plan_id,
        "version": plan_row["version"],
        "experiment": experiment,
        "bucket": bucket,
        "quota_buckets": count_row["c"],
    }


# Common domain-level aliases for callers that prefer the problem vocabulary.
reallocate = adjust_quotas
reallocate_quota = adjust_quotas
reallocate_quotas = adjust_quotas
adjust_bucket_quotas = adjust_quotas
change_quotas = adjust_quotas
update_bucket_quotas = adjust_quotas
reassign_buckets = adjust_quotas
redistribute_buckets = adjust_quotas
batch_reallocate_quotas = adjust_quotas
