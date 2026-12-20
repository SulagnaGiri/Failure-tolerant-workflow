"""Start one of the services on a dual-stack socket (IPv4 and IPv6 at once).

uvicorn's --host takes one address: "0.0.0.0" is IPv4 only and "::" is IPv6
only on Linux. Railway's private network needs IPv6 and its public proxy and
Docker port mapping use IPv4, so we bind one IPv6 socket with V6ONLY off,
which accepts both.

    APP_MODULE=mock_services.app:app PORT=8001 python scripts/serve.py
"""

import os
import socket
import sys
from pathlib import Path

import uvicorn

# Run as `python scripts/serve.py`: make the project root importable.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def dual_stack_socket(port: int) -> socket.socket:
    try:
        sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
        sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("::", port))
    except OSError:  # no IPv6 on this host: fall back to IPv4
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("0.0.0.0", port))
    sock.set_inheritable(True)
    return sock


def main() -> None:
    app = os.getenv("APP_MODULE", "workflow.app:app")
    port = int(os.getenv("PORT", "8000"))
    sock = dual_stack_socket(port)
    print(f"serving {app} on port {port} ({'IPv4+IPv6' if sock.family == socket.AF_INET6 else 'IPv4'})",
          flush=True)
    # Single worker on purpose: orders run as in-process tasks, and one process
    # owns resuming them after a restart.
    uvicorn.Server(uvicorn.Config(app, proxy_headers=True, forwarded_allow_ips="*")).run(sockets=[sock])


if __name__ == "__main__":
    main()
