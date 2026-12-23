"""Count actual v1 sample keys; never put a rejected key or value in a report."""

from pathlib import Path
import sys

# metrics_contract.verify uses the standalone module name too.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "metrics_contract"))
import contract
from contract import PREFIX, require

# This exporter has a canonical spelling and at most one dimension. Exact
# suffixes reject *any* path/ID, including a replacement with no count growth.
UNLABELED = frozenset({""})
BUCKETS = frozenset(f'{{le="{le}"}}' for le in (*contract.BOUNDS, "+Inf"))
ALLOWED = {PREFIX + name: UNLABELED for name in (*contract.GAUGES, *contract.PROCESS, contract.STORAGE)}
for family in contract.HISTOGRAMS:
    ALLOWED[PREFIX + family + "_bucket"] = BUCKETS
    ALLOWED[PREFIX + family + "_sum"] = UNLABELED
    ALLOWED[PREFIX + family + "_count"] = UNLABELED


def inspect_scrape(text):
    """Measure before normalization: Snapshot alone loses the wire labels."""
    observed = {name: set() for name in ALLOWED}
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        sample, _, _ = line.partition(" ")
        name, brace, tail = sample.partition("{")
        labels = brace + tail
        require(name in ALLOWED, "sample_name")
        seen = observed[name]
        require(labels not in seen, "duplicate_sample")
        require(len(seen) < len(ALLOWED[name]), "series_budget")
        require(labels in ALLOWED[name], "label_set")
        seen.add(labels)
    # Also enforce required families, exact bucket coverage, types and values.
    return contract.parse_prometheus(text), observed


def _stats(counts, unique, budget):
    peak = max(counts)
    require(peak <= unique <= budget, "series_union_budget")
    return {"budget": budget, "baseline": counts[0], "peak": peak, "final": counts[-1],
            "drop_from_peak": peak - counts[-1], "unique": unique}


def summarize(scrapes):
    require(scrapes, "no_scrapes")
    metrics = {}
    for name, allowed in ALLOWED.items():
        sets = [s[name] for s in scrapes]
        union = set().union(*sets)
        require(union <= allowed, "label_union")
        metrics[name] = _stats([len(s) for s in sets], len(union), len(allowed))
        metrics[name]["dimensions"] = ["le"] if allowed == BUCKETS else []
    # Optional process gauges may peak on different scrapes. Do not sum peaks.
    totals = [sum(map(len, s.values())) for s in scrapes]
    total = _stats(totals, sum(m["unique"] for m in metrics.values()), sum(map(len, ALLOWED.values())))
    return {"total": total, "metrics": metrics}
