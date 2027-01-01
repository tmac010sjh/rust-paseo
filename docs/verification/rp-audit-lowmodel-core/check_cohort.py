"""Compare only attribution metadata and done IDs. Never serialize live records."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
LIVE = HERE.parents[4]


def summarize():
    old = json.loads((HERE / "cohort.json").read_bytes())
    live = json.loads((LIVE / "status.json").read_bytes())
    rows = [i for i in live["subprojects"] if i["status"] == "done"]
    by_id = {i["id"]: i for i in rows}
    assert len(rows) == len(by_id)
    baseline = {i["id"] for i in rows if (i["finished_at"] or "") <= old["status_updated_at"]}
    def digest(ids):
        return sha256("".join(k + "\n" for k in sorted(ids)).encode()).hexdigest()

    assert digest(baseline) == old["done_ids_sha256"]
    pattern = re.compile(old["model_basename_pattern"])
    selected = {i["id"] for i in rows if any(pattern.fullmatch(i[k].split("/")[-1])
                for k in ("paseo_session_model", "active_model"))}
    assert selected == {i["id"] for i in old["selected_done"]}
    groups = Counter()
    for item in old["selected_done"]:
        row = by_id[item["id"]]
        assert (row["paseo_session_model"], row["active_model"], row["finished_at"],
                row["round_history"][-1]["outcome"]) == (
                    item["session"], item["active"], item["finished_at"], item["last_outcome"])
        if "verify_cmd" in item:
            assert item["verify_cmd"] == row["verify_cmd"]
        if item["session"]:
            assert item["active"] == item["session"] and item["finished_at"] and item["last_outcome"] == "done"
            groups["primary"] += 1
        elif item["finished_at"] and item["last_outcome"] == "done":
            groups["active_only_done"] += 1
        else:
            groups["active_only_conflict"] += 1
    hist = [r for i in rows for r in i["round_history"]]
    return dict(status_updated_at=live["updated_at"], subprojects=len(live["subprojects"]),
                done=len(rows), done_ids_sha256=digest(by_id), added_done=sorted(by_id.keys() - baseline),
                done_both=sum(bool(i["active_model"] and i["paseo_session_model"]) for i in rows),
                done_active_only=sum(bool(i["active_model"] and not i["paseo_session_model"]) for i in rows),
                done_no_model=sum(not (i["active_model"] or i["paseo_session_model"]) for i in rows),
                rounds=len(hist), rounds_with_model_key=sum(any("model" in k for k in r) for r in hist),
                selected=len(selected), groups=dict(groups), frozen_matches=True)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("requires normal Python assertions")
    print(json.dumps(summarize(), indent=2))
