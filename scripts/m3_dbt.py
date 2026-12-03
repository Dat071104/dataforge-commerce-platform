"""Repository-Python controller for live M3 commands using the pinned dbt CLI."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.m3_preflight import load_target_config, validate_manifest_boundary  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profiles-dir', type=Path, required=True)
    parser.add_argument('--vars', default='{}', help='Same JSON variables for validation and execution')
    parser.add_argument('--check-only', action='store_true', help='Validate/compile without starting the write lifecycle')
    parser.add_argument('command', choices=['build', 'run', 'test', 'snapshot', 'docs'])
    parser.add_argument('args', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command == 'docs' and args.args != ['generate']:
        parser.error('only docs generate is supported by the live M3 controller')
    allowed = {'--select', '-s', '--exclude', '--full-refresh', '--fail-fast', '--store-failures'}
    if any(x.startswith('-') and x not in allowed for x in args.args):
        parser.error('unsupported argument; routing/state overrides are forbidden')
    variables = json.loads(args.vars)
    if not isinstance(variables, dict):
        parser.error('--vars must be a JSON object')
    cfg = load_target_config()
    env = dict(os.environ, DBT_DATAFORGE_PROJECT_ID=cfg['project_id'],
               DATAFORGE_M3_ENTRY_PROJECT=cfg['project_id'],
               DATAFORGE_DQ_RESULTS_ENABLED='false', DATAFORGE_M3_ENTRY='validated-wrapper')
    executable = ROOT.parent / '_tools/dbtenv/Scripts/dbt.exe'
    tmp = ROOT / 'codex/runs/M3/dbt' / datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')
    tmp.mkdir(parents=True)
    common = ['--project-dir', str(ROOT / 'dbt/dataforge'), '--profiles-dir',
              str(args.profiles_dir.resolve()), '--target', 'm3_dev', '--target-path', str(tmp),
              '--no-partial-parse', '--vars', json.dumps(variables)]
    # Parse has no warehouse lifecycle. Validate every enabled node before compile/run.
    for command in ('parse', 'compile'):
        options = ['--no-introspect'] if command == 'compile' else []
        code = subprocess.call([str(executable), command, *common, *options], env=env)
        if code:
            return code
        manifest = json.loads((Path(tmp) / 'manifest.json').read_text(encoding='utf-8'))
        validate_manifest_boundary(manifest, expected_target_name='m3_dev',
                                   expected_project=cfg['project_id'], require_compiled=command == 'compile')
    if args.check_only:
        return 0
    invocation = ([str(executable), 'docs', 'generate', *common]
                  if args.command == 'docs'
                  else [str(executable), args.command, *common, *args.args])
    return subprocess.call(invocation, env=env)



if __name__ == '__main__':
    raise SystemExit(main())
