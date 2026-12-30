"""Reviewed fingerprints of the host-only bug specifications at 7d0caf857."""
import hashlib
import json

ARCHIVE_DIGEST = "bc64fd50b0f57cdeb22375e95f45ba5db03a820a9c7404c8362062a9b2eccd24"


def archived_sources(catalog):
    # Do not derive the set of historical obligations from the plan under
    # test. The public PRD remains mandatory. Mounted sources take precedence.
    path = catalog / "archived-sources.json"
    if path.is_symlink() or not path.is_file():
        raise ValueError("missing archived source inventory")
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != ARCHIVE_DIGEST:
        raise ValueError("unreviewed archived source inventory")
    return json.loads(data)
