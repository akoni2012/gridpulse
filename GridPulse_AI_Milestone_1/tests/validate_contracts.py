"""Design-only contract checks; install jsonschema with pip to run."""
import json
from pathlib import Path
from jsonschema import Draft202012Validator, FormatChecker
root = Path(__file__).resolve().parents[1] / 'contracts'
count = 0
for path in sorted((root / 'schemas').glob('*_v1.schema.json')):
    schema = json.loads(path.read_text())
    sample = json.loads((root / 'examples' / path.name.replace('.schema.json', '.json')).read_text())
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    validator.validate(sample)
    # Basic negative checks for required identity and unknown fields.
    assert not validator.is_valid({k:v for k,v in sample.items() if k != 'event_id'})
    assert not validator.is_valid({**sample, 'unexpected_field': True})
    count += 1
print(f'{count} schema/example pairs validated; required-field and unknown-field checks passed.')
