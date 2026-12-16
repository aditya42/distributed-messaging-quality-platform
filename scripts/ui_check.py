"""Optional UI regression check. Run with Playwright and a locally running app."""
import json
import os
from pathlib import Path

from playwright.sync_api import expect, sync_playwright


def run():
    output = Path("target")
    output.mkdir(exist_ok=True)
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(executable_path=os.getenv("CHROME_BIN"))
        page = browser.new_page(viewport={"width": 1380, "height": 920}, accept_downloads=True)
        errors = []
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.goto(os.getenv("BASE_URL", "http://127.0.0.1:8092/"))
        expect(page.locator("#led")).to_have_class("good", timeout=15_000)
        with page.expect_response("**/api/orders") as response:
            page.locator("#send").click()
        event = response.value.json()
        expect(page.locator("#trace")).to_contain_text(event["eventId"], timeout=15_000)
        expect(page.locator("#verdict")).to_have_text("PASS", timeout=12_000)
        with page.expect_response("**/api/orders") as replay:
            page.locator("#replay").click()
        assert replay.value.status == 200 and replay.value.json()["eventId"] == event["eventId"]
        expect(page.locator("#notice")).to_contain_text("original event ID")
        page.locator("#filter").select_option("issues")
        expect(page.locator("#rows .PASS")).to_have_count(0)
        page.locator("#filter").select_option("all")
        expect(page.locator("#rows .key").first).to_be_visible()
        page.locator("#rows .key").first.click()
        with page.expect_download() as download:
            page.get_by_text("Export JSON").click()
        content = json.loads(download.value.path().read_text())
        assert any(row["order"]["eventId"] == event["eventId"] for row in content["results"])
        page.reload()
        expect(page.locator("#led")).to_have_class("good")
        for width in (1380, 390):
            page.set_viewport_size({"width": width, "height": 920})
            assert page.evaluate("document.body.scrollWidth <= window.innerWidth")
            page.screenshot(path=str(output / f"dashboard-{width}.png"), full_page=True)
        browser.close()
        assert not errors, errors
        print("Dashboard passed submission, replay, filtering, export and responsive layout checks.")


if __name__ == "__main__":
    run()
