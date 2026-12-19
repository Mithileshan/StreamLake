"""Capture real running dashboard screenshots with Playwright (CI)."""
import os
from pathlib import Path
import time
import urllib.request

from playwright.sync_api import sync_playwright

URL = os.getenv("DASHBOARD_URL", "http://127.0.0.1:18501")
OUT = Path(os.getenv("SCREENSHOT_DIR", "evidence/screenshots"))


def wait_ready(url, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as response:
                if response.status == 200:
                    return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError(f"Dashboard did not become ready: {url}")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    wait_ready(URL)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1100})
        page.goto(URL, wait_until="networkidle", timeout=90000)
        page.wait_for_timeout(4000)
        page.screenshot(path=str(OUT / "streamlake_dashboard.png"), full_page=True)
        browser.close()
    print("saved", OUT / "streamlake_dashboard.png")


if __name__ == "__main__":
    main()
