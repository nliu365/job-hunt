"""John Deere Senior MLOps - technical phone screen warm-ups.

Part A: the easy/medium style that candidates report for John Deere screens.
Part B: small MLOps-flavoured tasks that fit this job description
         (data curation, evaluation, pipelines).
Run:  python practice.py
"""
import hashlib
import heapq
import json
from collections import Counter, defaultdict, deque
from functools import cmp_to_key


# ---------------------------------------------------------------- Part A ---
# A1. Count valid words in a sentence (reported John Deere question).
#     Ask what "valid" means. Here: letters only, optional single hyphen
#     between letters, optional one trailing punctuation mark (. , ! ?).
def count_valid_words(sentence):
    def valid(tok):
        if tok and tok[-1] in ".,!?":
            tok = tok[:-1]
        if not tok:
            return False
        hyphens = 0
        for i, c in enumerate(tok):
            if c == "-":
                hyphens += 1
                if hyphens > 1 or i == 0 or i == len(tok) - 1:
                    return False
                if not (tok[i - 1].isalpha() and tok[i + 1].isalpha()):
                    return False
            elif not c.isalpha():
                return False
        return True
    return sum(valid(t) for t in sentence.split())


# A2. Arrange non-negative ints to form the largest number (reported).
#     Plain sorting fails: 9 vs 34 -> compare concatenations a+b vs b+a.
def largest_number(nums):
    strs = sorted(map(str, nums), key=cmp_to_key(
        lambda a, b: (a + b < b + a) - (a + b > b + a)))
    out = "".join(strs)
    return "0" if out and out[0] == "0" else out


# A3. Balanced brackets ("identify valid JSON" usually reduces to this plus
#     json.loads in a try/except).
def balanced(s):
    pairs, stack = {")": "(", "]": "[", "}": "{"}, []
    for c in s:
        if c in "([{":
            stack.append(c)
        elif c in pairs:
            if not stack or stack.pop() != pairs[c]:
                return False
    return not stack


def is_valid_json(text):
    try:
        json.loads(text)
        return True
    except ValueError:
        return False


# A4. Top-k by a column (the reported SQL question, in Python and SQL).
#     SQL:  SELECT m.name, SUM(r.acres) AS total
#           FROM runs r JOIN machines m ON m.id = r.machine_id
#           GROUP BY m.name ORDER BY total DESC LIMIT 5;
def top_k(rows, key, value, k=5):
    totals = defaultdict(float)
    for r in rows:
        totals[r[key]] += r[value]
    return heapq.nlargest(k, totals.items(), key=lambda kv: (kv[1], kv[0]))


# A5. Merge overlapping intervals (e.g. recording sessions from one machine).
def merge_intervals(intervals):
    out = []
    for s, e in sorted(intervals):
        if out and s <= out[-1][1]:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return out


# ---------------------------------------------------------------- Part B ---
# B1. Train/val/test split that does not leak. Frames from one field/drive
#     are near-duplicates, so split by group id, and make it deterministic
#     with a hash so a sample never changes split when data is added.
def assign_split(group_id, val=0.1, test=0.1, salt="v1"):
    h = int(hashlib.sha256(f"{salt}:{group_id}".encode()).hexdigest(), 16)
    x = (h % 10_000) / 10_000
    return "test" if x < test else "val" if x < test + val else "train"


# B2. Detection evaluation: IoU, then precision/recall at an IoU threshold
#     with greedy matching by confidence.
def iou(a, b):                                   # boxes: (x1, y1, x2, y2)
    ix1, iy1 = max(a[0], b[0]), max(a[1], b[1])
    ix2, iy2 = min(a[2], b[2]), min(a[3], b[3])
    inter = max(0, ix2 - ix1) * max(0, iy2 - iy1)
    union = (a[2] - a[0]) * (a[3] - a[1]) + (b[2] - b[0]) * (b[3] - b[1]) - inter
    return inter / union if union > 0 else 0.0


def precision_recall(preds, gts, thr=0.5):
    """preds: [(box, score)], gts: [box]. Each gt matches at most one pred."""
    matched, tp = set(), 0
    for box, _ in sorted(preds, key=lambda p: -p[1]):
        best, best_j = 0.0, None
        for j, g in enumerate(gts):
            if j not in matched and (v := iou(box, g)) > best:
                best, best_j = v, j
        if best >= thr:
            matched.add(best_j)
            tp += 1
    return (tp / len(preds) if preds else 1.0, tp / len(gts) if gts else 1.0)


# B3. Order pipeline stages by dependency and detect a cycle (workflow DAG).
def topo_order(deps):
    """deps: {stage: [stages it depends on]}"""
    nodes = set(deps) | {d for ds in deps.values() for d in ds}
    indeg = {n: 0 for n in nodes}
    children = defaultdict(list)
    for n, ds in deps.items():
        for d in ds:
            children[d].append(n)
            indeg[n] += 1
    q = deque(sorted(n for n in nodes if indeg[n] == 0))
    order = []
    while q:
        n = q.popleft()
        order.append(n)
        for c in sorted(children[n]):
            indeg[c] -= 1
            if indeg[c] == 0:
                q.append(c)
    if len(order) != len(nodes):
        raise ValueError("cycle in pipeline")
    return order


# B4. Dataset manifest check: duplicates by content hash, missing labels,
#     class balance. The kind of validation gate that runs before training.
def validate_manifest(records):
    """records: [{"id", "sha", "label"}]"""
    seen, dups, missing = {}, [], []
    for r in records:
        if r["sha"] in seen:
            dups.append((seen[r["sha"]], r["id"]))
        else:
            seen[r["sha"]] = r["id"]
        if not r.get("label"):
            missing.append(r["id"])
    return {"duplicates": dups, "missing_label": missing,
            "class_counts": dict(Counter(r["label"] for r in records if r.get("label")))}


if __name__ == "__main__":
    assert count_valid_words("cat and  dog") == 3
    assert count_valid_words("!this  1-s b8d!") == 0
    assert count_valid_words("alice and  bob are playing stone-game10") == 5
    assert count_valid_words("he bought 2 pencils, 3 erasers, and 1  pencil-sharpener.") == 6
    assert largest_number([10, 2]) == "210" and largest_number([3, 30, 34, 5, 9]) == "9534330"
    assert largest_number([0, 0]) == "0"
    assert balanced("{[()]}") and not balanced("{[(])}") and not balanced("((")
    assert is_valid_json('{"a": [1, 2]}') and not is_valid_json("{'a': 1}")
    rows = [{"m": "8R", "acres": 10}, {"m": "9RX", "acres": 30}, {"m": "8R", "acres": 25}]
    assert top_k(rows, "m", "acres", 1) == [("8R", 35.0)]
    assert merge_intervals([[1, 3], [8, 10], [2, 6], [10, 12]]) == [[1, 6], [8, 12]]

    splits = Counter(assign_split(f"field-{i}") for i in range(5000))
    assert 0.07 < splits["val"] / 5000 < 0.13 and 0.07 < splits["test"] / 5000 < 0.13
    assert assign_split("field-7") == assign_split("field-7")
    assert abs(iou((0, 0, 2, 2), (1, 1, 3, 3)) - 1 / 7) < 1e-9 and iou((0, 0, 1, 1), (2, 2, 3, 3)) == 0
    p, r = precision_recall([((0, 0, 2, 2), .9), ((0, 0, 2, 2), .8), ((5, 5, 6, 6), .7)],
                            [(0, 0, 2, 2), (9, 9, 10, 10)])
    assert abs(p - 1 / 3) < 1e-9 and r == 0.5
    order = topo_order({"train": ["curate"], "curate": ["ingest"], "eval": ["train"],
                        "deploy": ["eval"]})
    assert order == ["ingest", "curate", "train", "eval", "deploy"]
    try:
        topo_order({"a": ["b"], "b": ["a"]})
        raise AssertionError
    except ValueError:
        pass
    rep = validate_manifest([{"id": 1, "sha": "x", "label": "weed"},
                             {"id": 2, "sha": "x", "label": "weed"},
                             {"id": 3, "sha": "y", "label": ""}])
    assert rep == {"duplicates": [(1, 2)], "missing_label": [3], "class_counts": {"weed": 2}}
    print("all tests passed")
