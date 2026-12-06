# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 MatrixArkAI
"""Run every discovered test in one library module, refusing incomplete output."""
import argparse
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time


class ModuleFailure(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise ModuleFailure(message)


def discovered(text):
    names = re.findall(r'^(\S+): test$', text, re.M)
    counts = re.findall(r'^(\d+) tests?, (\d+) benchmarks?$', text, re.M)
    require(len(counts) == 1, 'expected one discovery summary')
    require(counts[0] == (str(len(names)), '0'), 'discovery count mismatch')
    require(len(names) == len(set(names)), 'duplicate discovered test')
    return set(names)


def execution(text, names):
    count = len(names)
    header = f'running {count} ' + ('test' if count == 1 else 'tests')
    require(re.findall(r'^running .*$', text, re.M) == [header], 'execution count mismatch')
    rows = re.findall(r'^test (\S+) \.\.\. ', text, re.M)
    require(len(rows) == len(names) and set(rows) == names, 'executed names differ from discovery')
    summaries = re.findall(r'^test result:.*$', text, re.M)
    require(len(summaries) == 1, 'expected one execution summary')
    require(re.fullmatch(
        rf'test result: ok\. {count} passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out; finished in \d+(?:\.\d+)?s',
        summaries[0]) is not None, 'not every discovered test passed')


def capture(command, env):
    require(os.name == 'posix', 'the CI process-group runner requires a POSIX host')
    with tempfile.TemporaryFile(buffering=0) as spool:
        process = subprocess.Popen(command, stdout=spool, stderr=subprocess.STDOUT,
                                   env=env, start_new_session=True)
        deadline = time.monotonic() + 600
        try:
            while process.poll() is None:
                require(time.monotonic() < deadline, 'owned Cargo process exceeded ten minutes')
                require(os.fstat(spool.fileno()).st_size <= 16 << 20, 'owned Cargo output exceeded sixteen MiB')
                time.sleep(0.1)
            require(os.fstat(spool.fileno()).st_size <= 16 << 20, 'owned Cargo output exceeded sixteen MiB')
            spool.seek(0)
            text = spool.read().decode(errors='replace')
            print(text, end='', flush=True)
            require(process.returncode == 0, f'Cargo exited {process.returncode}')
            return text
        finally:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
                except ProcessLookupError:
                    process.wait()


def verify_module(filter, minimum, log, features=None, all_features=False, runner=capture):
    require(re.fullmatch(r'[A-Za-z_][A-Za-z0-9_:]*::', filter) is not None, 'expected a qualified module filter')
    require(minimum >= 1, 'the minimum must be positive')
    require(not (features and all_features), 'choose one feature mode')
    command = ['cargo', 'test', '--locked', '--lib']
    if features:
        require(re.fullmatch(r'[a-zA-Z0-9_-]+(?:,[a-zA-Z0-9_-]+)*', features) is not None, 'invalid feature list')
        command += ['--features', features]
    if all_features:
        command += ['--all-features']
    command += [filter, '--']
    env = dict(os.environ)
    env.pop('RUST_TEST_NOCAPTURE', None)
    env['CARGO_TERM_COLOR'] = 'never'
    log = Path(log)
    log.parent.mkdir(parents=True, exist_ok=True)
    listing = runner(command + ['--list', '--format', 'terse', '--color', 'never'], env)
    log.with_suffix('.list').write_text(listing)
    names = discovered(listing)
    require(len(names) >= minimum, f'discovery selected fewer than {minimum} controls')
    require(all(name.startswith(filter) or f'::{filter}' in name for name in names),
            'foreign module in discovery')
    ignored = runner(command + ['--ignored', '--list', '--format', 'terse', '--color', 'never'], env)
    log.with_suffix('.ignored.list').write_text(ignored)
    require(not discovered(ignored), 'a selected control is ignored')
    result = runner(command + ['--test-threads=1', '--color', 'never'], env)
    log.write_text(result)
    execution(result, names)
    print(f'Verified {len(names)} discovered controls for {filter}', flush=True)
    return names


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--filter', required=True)
    parser.add_argument('--minimum', type=int, required=True)
    parser.add_argument('--log', type=Path, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--features')
    mode.add_argument('--all-features', action='store_true')
    args = parser.parse_args()
    try:
        verify_module(args.filter, args.minimum, args.log, args.features, args.all_features)
    except ModuleFailure as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
