"""Run focused pytest with the repository's owned numeric resource identity."""
from pathlib import Path
import hashlib
import json
import os
import sys
from time import perf_counter

sys.path.insert(0, str(Path.cwd()))
import pytest
from scripts.validation_numeric import bind_numeric_environment, qualification_numeric_policy, numeric_policy_identity

root = Path('/workspace/scratch/f496214196e9')
paths = tuple(json.loads((root/'growth-production-manifest.json').read_text()))
def manifest():
    return {path:hashlib.sha256(Path(path).read_bytes()).hexdigest() for path in paths}
policy=qualification_numeric_policy()
bind_numeric_environment(os.environ,policy)
before=manifest()
started=perf_counter()
print(json.dumps({'runner_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), 'source_before':before, 'numeric_policy':numeric_policy_identity(policy), 'arguments':sys.argv[1:]}),flush=True)
code=pytest.main(sys.argv[1:])
after=manifest()
print(json.dumps({'pytest_exit':code,'elapsed_seconds':perf_counter()-started,'source_after':after,'source_stable':before==after}),flush=True)
raise SystemExit(code if before==after else 99)
