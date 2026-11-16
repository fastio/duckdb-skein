#!/bin/bash
# Creates the harness Python environment in .venv: Python 3.12 (DuckDB 2.0 needs >= 3.11) and the single-node
# reference engine, duckdb 2.0.0 with the iceberg / avro extensions. Uses uv; downloads it into .tools if missing.
set -euo pipefail
cd "$(dirname "$0")"

UV="$(command -v uv || true)"
if [ -z "$UV" ]; then
	mkdir -p .tools
	if [ ! -x .tools/uv ]; then
		case "$(uname -s)-$(uname -m)" in
		Darwin-arm64) asset=uv-aarch64-apple-darwin ;;
		Darwin-x86_64) asset=uv-x86_64-apple-darwin ;;
		Linux-x86_64) asset=uv-x86_64-unknown-linux-gnu ;;
		Linux-aarch64) asset=uv-aarch64-unknown-linux-gnu ;;
		*) echo "unsupported platform"; exit 1 ;;
		esac
		curl -fsSL "https://github.com/astral-sh/uv/releases/latest/download/$asset.tar.gz" | tar xz -C .tools
		mv ".tools/$asset/uv" .tools/uv
	fi
	UV="$PWD/.tools/uv"
fi

export UV_PYTHON_INSTALL_DIR="$PWD/.tools/python" UV_CACHE_DIR="$PWD/.tools/cache"
[ -x .venv/bin/python ] || "$UV" venv --python 3.12 .venv
"$UV" pip install --python .venv/bin/python -q duckdb==2.0.0
# lake/handcraft.py writes Iceberg commits by hand
"$UV" pip install --python .venv/bin/python -q fastavro pyarrow
.venv/bin/python -c "
import duckdb
c = duckdb.connect()
for e in ('iceberg', 'avro'):
    c.execute(f'INSTALL {e}'); c.execute(f'LOAD {e}')
print('harness environment ready: duckdb', duckdb.__version__)
"
