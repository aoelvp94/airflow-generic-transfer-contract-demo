"""Gate scheduler startup on both public and execution API readiness.

Cadwyn generates execution API versioned routes synchronously on first ASGI
request. Probe the unregistered execution root before tasks can be scheduled;
a 404 here proves that the mounted application finished initialization.
"""

from urllib.error import HTTPError
from urllib.request import urlopen


def main() -> None:
    with urlopen("http://127.0.0.1:18080/api/v2/monitor/health", timeout=5) as response:
        if response.status != 200:
            raise RuntimeError(f"Public API health returned {response.status}")
    try:
        with urlopen("http://127.0.0.1:18080/execution/", timeout=120) as response:
            raise RuntimeError(f"Expected execution root 404, got {response.status}")
    except HTTPError as error:
        if error.code != 404:
            raise


if __name__ == "__main__":
    main()
