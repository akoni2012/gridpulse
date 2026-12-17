# Authoring validation evidence

These files come from the full offline authoring run using namespace validation, seed 42, 1,000 meters, 30 days and the default start. The run ID will differ for a new namespace. The manifest contains reproducibility checksums (regenerate the files locally); historical data and the 175 MB live rehearsal are deliberately not shipped. Ground truth is synthetic test evidence only.

- T01.json and full-history-validation.txt: full history integrity/count/interval reconciliation.
- full-history-repeat.txt: exact manifest/hash repeat.
- run-summary.json and canonical-dry-run.txt: all producer-side records validated, written locally.
- canonical-check.json, canonical-assertions.txt: exact observed output assertions.
- incident_expectations.jsonl: local ground truth.
- unit-tests.txt: seven offline automated tests, including full-schema validation of a smaller dataset.
- No T02-kafka.json: the actual live Kafka test must be executed against the working Milestone 1 stack.
