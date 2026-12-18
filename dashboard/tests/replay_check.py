"""Browser smoke test against actual persisted replay sessions."""

from pathlib import Path
from playwright.sync_api import sync_playwright, expect


def main():
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(
            viewport={"width": 1440, "height": 1100}, accept_downloads=True
        )
        page.goto("http://127.0.0.1:8502")
        page.get_by_role("combobox").first.click()
        page.get_by_role("option", name="Streaming Replay", exact=True).click()
        expect(
            page.get_by_role("heading", name="Streaming Replay", exact=True)
        ).to_be_visible(timeout=30000)
        expect(page.get_by_text("Décisions persistées", exact=True)).to_be_visible(
            timeout=30000
        )
        expect(page.get_by_test_id("stException")).to_have_count(0)
        with page.expect_download() as download:
            page.get_by_role("button", name="Exporter le replay CSV").click()
        output = Path("shared_data/replay/evidence")
        output.mkdir(parents=True, exist_ok=True)
        download.value.save_as(output / "dashboard-export.csv")
        page.screenshot(path=str(output / "streaming-replay.png"), full_page=True)
        browser.close()
        print("Replay page, persisted decisions, CSV and screenshot: passed")


if __name__ == "__main__":
    main()
