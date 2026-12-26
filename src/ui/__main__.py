"""Run the local web UI via ``python -m src.ui``."""

from __future__ import annotations

import argparse

import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(description="Start the Engineering Data Reconciliation web UI.")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8000, help="Bind port (default: 8000)")
    args = parser.parse_args()

    print(f"Open in browser: http://{args.host}:{args.port}")
    uvicorn.run("src.ui.app:app", host=args.host, port=args.port, reload=False)


if __name__ == "__main__":
    main()

