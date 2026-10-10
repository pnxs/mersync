#!/usr/bin/env python3
"""Reproducible static-HTTP smoke/full scenarios; write measurements as JSONL."""
import argparse
import concurrent.futures
import functools
import http.server
import json
import pathlib
import random
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.request


class Static(http.server.SimpleHTTPRequestHandler):
    """Serve only the public store tree, with single byte ranges as nginx does."""

    def do_GET(self):
        if not self.path.startswith(('/v1/', '/v2/')):
            self.send_error(404)
            return
        spec = self.headers.get('Range')
        if spec is None:
            super().do_GET()
            return
        path = pathlib.Path(self.translate_path(self.path))
        try:
            start, end = (int(v) for v in spec.removeprefix('bytes=').split('-'))
            with path.open('rb') as f:
                f.seek(start)
                body = f.read(end - start + 1)
        except (OSError, ValueError):
            self.send_error(404)
            return
        self.send_response(206)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='target/release/mersync')
    parser.add_argument('--full', action='store_true', help='1M files and 1 GiB insertion case')
    parser.add_argument('--clients', type=int, default=0, help='optional simultaneous static ref readers (1000 for full load)')
    parser.add_argument('--format', choices=('v1', 'v2'), default='v2', help='published store layout')
    args = parser.parse_args()
    binary = str(pathlib.Path(args.binary).resolve())

    def run(label, *command):
        result = subprocess.run([binary, '--json', *map(str, command)], check=True, capture_output=True, text=True)
        row = dict(case=label, **json.loads(result.stdout))
        print(json.dumps(row), flush=True)
        return row

    with tempfile.TemporaryDirectory(prefix='mersync-benchmark-') as tmp:
        root = pathlib.Path(tmp)
        repo, src, state, output = [root / p for p in ('repo', 'source', 'state', 'output')]
        src.mkdir()
        # Hierarchical small files, with a fixed total rather than a flat unbounded directory.
        files = 1_000_000 if args.full else 1000
        for i in range(files):
            path = src / f'd{i // 1000:04}' / f'f{i:08}'
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(b'unchanged-small-file\n')
        run('small-files-publish-A', 'publish', '--format', args.format, '--source', src, '--store', repo)
        handler = functools.partial(Static, directory=str(repo))
        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        url = f'http://127.0.0.1:{server.server_port}'
        try:
            def sync(label, target='latest'):
                return run(label, 'sync', '--url', url, '--allow-http', '--target', target, '--state', state, '--output', output)
            a = sync('small-files-baseline')['result']['target']
            for i in range(100):
                (src / f'd{i // 1000:04}' / f'f{i:08}').write_bytes(f'changed {i}\n'.encode())
            run('small-files-publish-B', 'publish', '--source', src, '--store', repo)
            sync('small-files-change-100')
            # Stream deterministic data, without allocating the whole large file.
            rng = random.Random(7)
            size = 1024 ** 3 if args.full else 16 * 1024 ** 2
            big = src / 'big'
            with big.open('wb') as f:
                for _ in range(size // (1024 * 1024)):
                    f.write(rng.randbytes(1024 * 1024))
            run('large-file-publish-A', 'publish', '--source', src, '--store', repo)
            before = sync('large-file-baseline')['result']['target']
            temporary = src / 'big-new'
            with big.open('rb') as old, temporary.open('wb') as new:
                new.write(old.read(1024))
                new.write(b'x' * 1024)
                shutil.copyfileobj(old, new, 1024 * 1024)
            temporary.replace(big)
            run('large-file-publish-B', 'publish', '--source', src, '--store', repo)
            latest = sync('large-file-insert-1KiB')['result']['target']
            run('incremental-package', 'sync', '--mode', 'incremental', '--url', url, '--allow-http', '--from', before, '--target', latest, '--state', root / 'import-state', '--output', root / 'package', '--changes', root / 'package/changes.json')
            # Format-agnostic immutable partitions.
            partitions = src / 'partitions'
            partitions.mkdir()
            for i in range(1000):
                (partitions / f'{i:04}.parquet').write_bytes(rng.randbytes(1024))
            run('partition-publish-A', 'publish', '--source', src, '--store', repo)
            sync('partition-baseline')
            (partitions / '0000.parquet').write_bytes(rng.randbytes(1024))
            run('partition-publish-B', 'publish', '--source', src, '--store', repo)
            sync('partition-change-1-of-1000')
            for i in range(30):
                (src / 'daily').write_text(str(i))
                run(f'offline-publish-{i+1}', 'publish', '--source', src, '--store', repo)
            sync('offline-skip-30')
            sync('rollback', a)
            if args.clients:
                started = time.monotonic()
                def request(_):
                    with urllib.request.urlopen(f'{url}/{args.format}/refs/latest', timeout=60) as response:
                        return len(response.read())
                with concurrent.futures.ThreadPoolExecutor(max_workers=args.clients) as pool:
                    total = sum(pool.map(request, range(args.clients)))
                print(json.dumps(dict(case='static-concurrent-ref-readers', clients=args.clients, requests=args.clients, bytes=total, seconds=time.monotonic()-started)), flush=True)
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


if __name__ == '__main__':
    main()
