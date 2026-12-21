"""Reaper R53-R69: evidence-preserving diagnosis of a settled investigation.

The input is a frozen independently enumerated graph and actual observed cut.
This module proposes and localizes; it has no ability to mutate or grant repairs.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from itertools import combinations
import hashlib
import json
from pathlib import Path
from typing import Mapping

PASSED = {"qualified", "passed", "accepted"}
FAILED = {"failed", "rejected", "wrong", "forbidden"}
BLOCKED = {"blocked", "budget", "denied", "stopped", "held"}
EXCLUDED = {"excluded", "inapplicable", "outside"}
UNKNOWN = {"unknown", "observer-gap", "unverified", "unavailable", "transport-only", "uncertain", "missing-return"}
MISSING = {"missing", "unobserved", "due", "missing_return"}


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":"), allow_nan=False).encode("utf-8")).hexdigest()


def disposition(value):
    state = str(value or "unobserved").lower().replace("_", "-")
    if state in PASSED:
        return "passed"
    if state in FAILED:
        return "failed"
    if state in BLOCKED:
        return "blocked"
    if state in EXCLUDED:
        return "excluded"
    if state in UNKNOWN:
        return "unknown"
    return "unobserved"


def _rows(matrix):
    if isinstance(matrix, Mapping):
        for key in ("rows", "matrix", "placements"):
            if key in matrix:
                matrix = matrix[key]
                break
    if not isinstance(matrix, (list, tuple)):
        raise ValueError("Canary matrix must provide ordered row records")
    if not all(isinstance(row, Mapping) for row in matrix):
        raise ValueError("Canary matrix contains non-record rows")
    return [dict(row) for row in matrix]


def _endpoint(row, name):
    value = row.get(name, row.get("reader") if name == "consumer" else None)
    if isinstance(value, Mapping):
        return value.get("node") or value.get("key") or value.get("id")
    return value


def _ancestors(key, graph):
    known = {key}
    front = [key]
    while front:
        for predecessor in graph.get(front.pop(), ()):
            if predecessor not in known:
                known.add(predecessor)
                front.append(predecessor)
    return known


def _edge_state(row):
    explicit = str(row.get("disposition", row.get("status", row.get("state", "unobserved")))).lower()
    if row.get("transport_only") or explicit in UNKNOWN:
        return "unknown"
    if explicit in {"missing", "duplicate", "unexpected", "stale", "conflict", "wrong"}:
        return explicit
    if explicit in BLOCKED:
        return "blocked"
    if explicit in EXCLUDED:
        return "excluded"
    if row.get("qualified") is True or explicit in {"matched", "qualified"} and row.get("observed") is not False:
        return "passed"
    if explicit in FAILED:
        return "failed"
    if row.get("observed") is True or explicit in {"read", "unqualified", "transport", "observed"}:
        return "unknown"
    return "missing"


def _predictions(factors, nodes):
    relevant = set(factors)
    predicted = sorted(k for k, record in nodes.items() if relevant <= record["factors"])
    failures = {k for k, record in nodes.items() if record["state"] == "failed"}
    successes = {k for k, record in nodes.items() if record["state"] == "passed"}
    unknown = sorted(set(predicted) - failures - successes)
    return {"members": sorted(relevant), "factor": next(iter(relevant)) if len(relevant) == 1 else None,
            "predicted_failures": sorted(set(predicted) & failures),
            "contrary_successes": sorted(set(predicted) & successes),
            "residual_failures": sorted(failures - set(predicted)), "unknown": unknown,
            "causally_qualified": False}


def diagnose(matrix, settled_cut, *, dependencies, observer_controls=None, investigation=None):
    """Register, reconcile, localize, transpose, contrast and propose R53-R69 evidence.

    An unresolved or unqualified observation restricts conclusions. Returned
    hypotheses and findings do not authorize mutation, inference or probes.
    """
    if not isinstance(settled_cut, Mapping) or not isinstance(dependencies, Mapping):
        raise ValueError("A frozen cut and independently enumerated dependency graph are required")
    graph = {str(k): tuple(str(p) for p in v) for k, v in dependencies.items()}
    expected_nodes = set(graph) | {p for parents in graph.values() for p in parents}
    rows = _rows(matrix)
    actual_nodes = set(settled_cut)
    graph_nodes = expected_nodes | actual_nodes
    nodes = {}
    for key in sorted(graph_nodes):
        actual = settled_cut.get(key, {})
        if not isinstance(actual, Mapping):
            actual = {"state": actual}
        ancestors = _ancestors(key, graph)
        factors = set(str(item) for item in actual.get("factors", ()))
        factors.update("operation:" + predecessor for predecessor in ancestors)
        factors.update(str(actual[field]) for field in ("input_revision", "observer", "environment")
                       if actual.get(field) is not None)
        nodes[key] = {"state": disposition(actual.get("state")), "actual": dict(actual),
                      "factors": factors, "ancestors": ancestors}
    node_counts = Counter(item["state"] for item in nodes.values())
    node_counts.update({state: 0 for state in ("passed", "failed", "blocked", "excluded", "unknown", "unobserved")
                        if state not in node_counts})
    expected_edges = {(p, c) for c, parents in graph.items() for p in parents}
    by_endpoint = defaultdict(list)
    edge_counts = Counter()
    occurrence_counts = Counter()
    reconciliation = []
    for ordinal, row in enumerate(rows):
        endpoints = (_endpoint(row, "producer"), _endpoint(row, "consumer"))
        by_endpoint[endpoints].append(row)
        state = _edge_state(row)
        expected = (endpoints in expected_edges or row.get("expected") is not None or
                    row.get("placement") is not None or row.get("placement_key") is not None) and row.get("guard") != "unexpected"
        if not expected or row.get("expected") is False:
            state = "unexpected"
        edge_counts[state] += 1
        # Canary v1 matrix exposes occurrence multiplicities: do not mistake
        # one placement row for one event when a loop/recursive frame repeats.
        for field in ("expected_count", "actual_count", "matched_count", "qualified_count",
                      "missing_count", "extra_count", "invalid_count", "failed_count", "transport_count"):
            count = row.get(field)
            if type(count) is int and count >= 0:
                occurrence_counts[field] += count
        reconciliation.append({"ordinal": ordinal, "producer": endpoints[0], "consumer": endpoints[1],
                               "state": state, "raw": row})
    for producer, consumer in sorted(expected_edges - set(by_endpoint), key=str):
        state = "blocked" if nodes[consumer]["state"] == "blocked" else "missing"
        edge_counts[state] += 1
        reconciliation.append({"producer": producer, "consumer": consumer, "state": state, "raw": None})
    for name in ("passed", "failed", "blocked", "excluded", "unknown", "missing", "duplicate",
                 "unexpected", "stale", "wrong", "conflict"):
        edge_counts.setdefault(name, 0)
    faults = {k for k, n in nodes.items() if n["state"] == "failed"}
    successes = {k for k, n in nodes.items() if n["state"] == "passed"}
    findings = []
    for key in sorted(faults):
        ancestors = nodes[key]["ancestors"]
        upstream = (ancestors - {key}) & faults
        first = sorted(p for p in upstream if not (_ancestors(p, graph) - {p}) & faults)
        first = first or [key]
        uncertain = sorted(p for p in ancestors - {key} if nodes[p]["state"] in {"unknown", "unobserved"})
        evidence = [edge for edge in reconciliation if edge["consumer"] in ancestors and edge["state"] != "passed"]
        influence = nodes[key]["factors"]
        contrary = sorted(p for p in successes if influence & nodes[p]["factors"])
        contrasts = sorted(({"success": p, "difference": sorted(influence ^ nodes[p]["factors"]),
                             "shared": sorted(influence & nodes[p]["factors"])} for p in successes),
                           key=lambda x: (len(x["difference"]), x["success"]))
        findings.append({"failed": key, "earliest_supported": first[0], "earliest_supported_candidates": first,
                         "localization": "uncertain-interval" if uncertain else ("upstream-supported" if upstream else "local-supported"),
                         "source_receipt": nodes[key]["actual"].get("receipt"),
                         "unresolved_upstream": uncertain, "evidence": evidence, "contrary_successes": contrary,
                         "contrasts": contrasts, "proposed_investigation": "seek distinguishing intervention at responsible premise",
                         "authority_granted": False})
    factors = sorted({factor for key in faults for factor in nodes[key]["factors"]})
    hypotheses = [_predictions([factor], nodes) for factor in factors]
    # Joint conditions are intersections, never a union of their constituents.
    # Enumerate pairs under an explicit finite frontier. Higher-order models remain open.
    candidate_pairs = {pair for key in faults for pair in combinations(sorted(nodes[key]["factors"]), 2)}
    # The caller may commission a finite hypothesis budget. Keep the exact
    # uncovered frontier rather than silently dropping work.
    limit = (investigation or {}).get("pair_allowance")
    if limit is not None and (type(limit) is not int or limit < 0):
        raise ValueError("pair_allowance must be a nonnegative integer")
    ordered_pairs = sorted(candidate_pairs)
    selected_pairs = ordered_pairs if limit is None else ordered_pairs[:limit]
    for members in selected_pairs:
        hypotheses.append(_predictions(members, nodes))
    hypotheses.sort(key=lambda h: (len(h["contrary_successes"]) + len(h["residual_failures"]),
                                   len(h["members"]), h["members"]))
    discriminators = []
    if len(hypotheses) > 1:
        lead = hypotheses[0]
        for rival in hypotheses[1:]:
            lead_hits = set(lead["predicted_failures"] + lead["contrary_successes"] + lead["unknown"])
            rival_hits = set(rival["predicted_failures"] + rival["contrary_successes"] + rival["unknown"])
            difference = sorted(lead_hits ^ rival_hits)
            if difference:
                candidate = difference[0]
                discriminators.append({"case": candidate, "leading": lead["members"], "rival": rival["members"],
                                       "leading_predicts_failure": candidate in lead_hits,
                                       "rival_predicts_failure": candidate in rival_hits,
                                       "action": "freeze prediction and seek a fresh local lawful/adverse intervention",
                                       "authorized": False})
        if not discriminators:
            discriminators.append({"case": None, "leading": lead["members"], "rival": hypotheses[1]["members"],
                                   "action": "seek a fresh condition distinguishing rival explanations", "authorized": False})
    controls = observer_controls or {}
    observer_qualified = all(controls.get(case) is True for case in ("lawful", "faulty", "missing"))
    reverse = {factor: {"failures": sorted(k for k in faults if factor in nodes[k]["factors"]),
                        "successes": sorted(k for k in successes if factor in nodes[k]["factors"]),
                        "unknown": sorted(k for k in graph_nodes - (faults | successes)
                                          if factor in nodes[k]["factors"])} for factor in factors}
    return {"algorithm": "R53-R69", "cut_revision": digest(dict(settled_cut)), "matrix_revision": digest(rows),
            "expected_graph_revision": digest(graph), "scope_complete": expected_nodes <= actual_nodes and
                node_counts["unknown"] == 0 and node_counts["unobserved"] == 0 and edge_counts["missing"] == 0
                and edge_counts["unknown"] == 0,
            "observer_qualified": observer_qualified, "observer_controls": controls,
            "coverage": {"nodes": dict(node_counts), "edges": dict(edge_counts), "occurrences": dict(occurrence_counts),
                         "expected_nodes": len(expected_nodes), "observed_nodes": len(actual_nodes),
                         "expected_edges": len(expected_edges), "matrix_rows": len(rows)},
            "expected_but_missing": sorted(expected_nodes - actual_nodes),
            "unexpected_nodes": sorted(actual_nodes - expected_nodes), "reconciliation": reconciliation,
            "settled_cut": dict(settled_cut), "findings": findings, "transposition": reverse,
            "hypotheses": hypotheses, "search_frontier": {"pair_candidates": len(ordered_pairs),
                 "pairs_examined": len(selected_pairs), "unexamined_pairs": [list(pair) for pair in ordered_pairs[len(selected_pairs):]],
                 "higher_order_rules": "open"},
            "discriminator": discriminators[0] if discriminators else None,
            "investigation": investigation or {}, "repairs": [], "grant": False,
            "terminal": "qualified repair proposal requires independent distinguishing evidence and a separate authority"}


def compare(before, after):
    """R68/R69: align supplied stable case identities and preserve denominators."""
    old = {k: disposition(v.get("state")) for k, v in before.items()}
    new = {k: disposition(v.get("state")) for k, v in after.items()}
    shared = old.keys() & new.keys()
    return {"before_count": len(old), "after_count": len(new),
            "corrected": sorted(k for k in shared if old[k] == "failed" and new[k] == "passed"),
            "persistent": sorted(k for k in shared if old[k] == new[k] == "failed"),
            "regressed": sorted(k for k in shared if old[k] == "passed" and new[k] == "failed"),
            "newly_exposed": sorted(k for k in new if new[k] == "failed" and old.get(k) in (None,"unknown","blocked","unobserved","excluded")),
            "removed": sorted(old.keys() - new.keys()), "newly_blocked": sorted(k for k in shared if old[k] != "blocked" and new[k] == "blocked"),
            "still_unknown": sorted(k for k in new if new[k] in ("unknown","unobserved")),
            "before_revision": digest(before), "after_revision": digest(after), "grant": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    d = commands.add_parser("diagnose")
    d.add_argument("packet", type=Path)
    c = commands.add_parser("compare")
    c.add_argument("before", type=Path)
    c.add_argument("after", type=Path)
    args = parser.parse_args()
    read = lambda path: json.loads(path.read_bytes())
    if args.command == "diagnose":
        output = diagnose(**read(args.packet))
    else:
        output = compare(read(args.before), read(args.after))
    print(json.dumps(output, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()

