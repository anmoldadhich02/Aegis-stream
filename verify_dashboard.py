"""Exercise the real simulator, TCP server and dashboard in a fresh database."""
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from playwright.sync_api import expect, sync_playwright


def main():
    with tempfile.TemporaryDirectory() as directory:
        server = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "api:app", "--port", "18674"],
            env=dict(os.environ, AEGIS_DB=str(Path(directory) / "test.db")),
        )
        url = "http://127.0.0.1:18674"
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("Uvicorn exited before serving requests")
                try:
                    with urlopen(url + "/decisions", timeout=1):
                        break
                except URLError:
                    time.sleep(0.1)
            else:
                raise TimeoutError("Server startup timed out")
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch()
                page = browser.new_page()
                page.goto(url)
                page.get_by_role("link", name="Live Transaction Monitor").click()
                expect(page.get_by_text("Waiting for the first payment.")).to_be_visible()
                command = [sys.executable, "simulate.py", "--url", url + "/transactions", "--count", "20"]
                for status in ("201", "200"):
                    result = subprocess.run(command, check=True, capture_output=True, text=True)
                    lines = result.stdout.splitlines()
                    assert len(lines) == 20 and all(line.startswith(status + " ") for line in lines)
                    expect(page.locator("tbody tr")).to_have_count(20)
                    expect(page.get_by_role("cell", name="review", exact=True)).to_have_count(7)
                    expect(page.get_by_role("cell", name="allow", exact=True)).to_have_count(13)
                browser.close()
        finally:
            server.terminate()
            server.wait(timeout=10)


if __name__ == "__main__":
    main()
