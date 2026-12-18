"""Map locally verified ETL05 staging fields to immutable destination URIs.
Does NOT publish/register or upload any data. Run from repository root.
"""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingestion.manifest import verify
from common.bronze import validate_descriptor


def prepare(stage_dir, max_rows, root, source_uri, chunk_base_uri, output, batch=None,
            expected_source=None, expected_digest=None, expected_raw=None, expected_records=None):
    stage_dir, output = Path(stage_dir), Path(output)
    evidence = verify(stage_dir, max_rows=max_rows, expected_source=expected_source,
                      expected_digest=expected_digest, expected_raw=expected_raw,
                      expected_records=expected_records)
    m = json.loads((stage_dir / "manifest.json").read_text(encoding="utf-8"))
    chunks = [x for x in m["chunks"] if not batch or x["batch_id"] == batch]
    if not chunks:
        raise ValueError("No selected chunk found")
    descriptors = []
    for chunk in chunks:
        d = {k: chunk[k] for k in ("batch_id", "source_id", "source_file_id", "checksum",
                                    "chunk_checksum", "event_date", "ingestion_mode", "record_count",
                                    "chunk_bytes")}
        d.update(source_uri=source_uri, chunk_uri=chunk_base_uri.rstrip("/") + "/" + chunk["chunk_file"],
                 raw_bytes=m["raw_bytes"], manifest_sha256=evidence["manifest_sha256"])
        validate_descriptor(d, root.rstrip("/"))
        descriptors.append(d)
    output.mkdir(parents=True, exist_ok=True)
    for d in descriptors:
        p = output / (d["batch_id"] + ".json")
        contents = json.dumps(d, indent=2, ensure_ascii=False) + "\n"
        if p.exists():
            if json.loads(p.read_text(encoding="utf-8")) != d:
                raise ValueError("Descriptor already exists with OTHER content: " + str(p))
        else:
            with p.open("x", encoding="utf-8") as f:
                f.write(contents)
    return descriptors


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--stage-dir", required=True)
    p.add_argument("--max-rows-per-chunk", required=True, type=int)
    p.add_argument("--root-uri", required=True)
    p.add_argument("--source-uri", required=True)
    p.add_argument("--chunk-base-uri", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--batch-id")
    p.add_argument("--expected-source-id")
    p.add_argument("--expected-sha256")
    p.add_argument("--expected-raw-bytes", type=int)
    p.add_argument("--expected-records", type=int)
    a = p.parse_args()
    ds = prepare(a.stage_dir, a.max_rows_per_chunk, a.root_uri, a.source_uri,
                 a.chunk_base_uri, a.output, a.batch_id, a.expected_source_id,
                 a.expected_sha256, a.expected_raw_bytes, a.expected_records)
    print(json.dumps({"status": "DESCRIPTORS_PREPARED_NOT_REGISTERED", "batches": ds}, indent=2))


if __name__ == "__main__":
    main()
