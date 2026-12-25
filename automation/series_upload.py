"""
series_upload.py - many small JSON files to R2, only those that have changed (v1.0, 2026-12-25)

Used by validator_series.py and provider_series.py. What is there already is remembered in a file next to
the data, {name: first characters of its sha256}, so an epoch costs as many requests as there are changes.
"""

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

WORKERS = 8


def body(doc):
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode()


def remembered(path):
    try:
        return json.loads(Path(path).read_text())
    except (FileNotFoundError, ValueError):
        return {}


def send(docs, prefix, memory, config):
    """docs: {name: document}, put under <prefix><name>.json. Returns (sent, [why a file has failed])."""
    import r2_upload
    seen, bodies = remembered(memory), {name: body(doc) for name, doc in docs.items()}
    marks = {name: hashlib.sha256(b).hexdigest()[:16] for name, b in bodies.items()}
    todo = [name for name in bodies if seen.get(name) != marks[name]]
    s3, bucket = r2_upload.make_s3_client(config), config["r2"]["bucket"]

    def one(name):
        try:
            s3.put_object(Bucket=bucket, Key=f"{prefix}{name}.json", Body=bodies[name], ContentType="application/json",
                          CacheControl="public, max-age=3600")
            return name, None
        except Exception as e:                # the text of the error can contain the address of the account
            return name, type(e).__name__

    with ThreadPoolExecutor(WORKERS) as pool:
        results = list(pool.map(one, todo))
    seen.update({name: marks[name] for name, why in results if why is None})
    Path(memory).parent.mkdir(parents=True, exist_ok=True)
    Path(memory).write_text(json.dumps(seen))
    return len([1 for _, why in results if why is None]), [why for _, why in results if why]
