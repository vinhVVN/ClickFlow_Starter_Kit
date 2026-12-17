# Fixture and tests
Run `python -m unittest discover -s tests -v` at repository root (Python 3.10+). No Spark is required for these reference tests. They verify staging/identity, fixture expected counts, reference funnel/ML rules, syntax/contract and XML. They do not verify production Spark jobs, cluster, SQL BI, Airflow or Kafka.

- `fixtures/multi.csv` E01–E07, `fixtures/cosmetics.csv` E08–E10; numeric IDs and same source-local IDs intentionally overlap. `late_multi.csv` E11 late purchase in S2 (same source, other file). Finalized coverage is assumed for oracle. `expected/funnel.json` exact expected 10→11 events, 4 sessions, 5 pairs; ordered 4/3/1→4/3/2. Replaying E11 twice must not increase count. Price/brand synthetic. All these CSVs are test-only, not dataset source.
- `fixtures/invalid.csv`: malformed timestamp, invalid event type, missing ID, negative price (retain event with price invalid), missing session (retain event), malformed field count. TV2 writes Spark quarantine tests; stdlib tests only verify preservation of malformed raw fields, not Silver cleaning.
- `fixtures/ml_events.csv`: m10 future purchase, m11 no purchase, m12 already purchased, m13 tie across cutoff, m14 fewer than 3 events, m15 unfinished; see expected/ml.json. Reference oracle assumes finalized m10–m14, m15 open. Actual job computes closure from source_progress. Use source coverage test interval with enough margins.
- `reference_logic.py` is an oracle for tiny data, not distributed code to run full data. Compare Spark output using same expected JSON; don't implement Spark by collecting to Python.

See integration/README.md for tests owners must execute on actual cluster. Record actual outputs with app/run IDs; no fake success.
