"""Browser acceptance test and capture of the six desktop views. Start the app first."""

import os
import re
from pathlib import Path
from playwright.sync_api import sync_playwright, expect

ROOT = Path(__file__).resolve().parents[1]
NAMES = [
    "Vue d’ensemble",
    "Tendances",
    "Exploration",
    "Prévisions J+1",
    "Évaluation ML",
    "Sources & pipeline",
]
HEADINGS = [
    "Vue d’ensemble",
    "Tendances technologiques",
    "Exploration et comparaison",
    "Prévisions et replay J+1",
    "Évaluation du Machine Learning",
    "Sources, qualité et pipeline",
]
FILES = [
    "01-vue-ensemble",
    "02-tendances",
    "03-exploration",
    "04-previsions",
    "05-evaluation",
    "06-pipeline",
]


def run():
    output = ROOT / "captures"
    output.mkdir(exist_ok=True)
    with sync_playwright() as pw:
        browser = pw.chromium.launch(
            channel=os.getenv("TRENDCAST_BROWSER", "msedge"), headless=True
        )
        page = browser.new_page(
            viewport={"width": 1512, "height": 1040},
            device_scale_factor=1,
            locale="fr-FR",
        )
        page.set_default_timeout(18000)
        faults = []
        page.on("pageerror", lambda error: faults.append(str(error)))
        page.goto(os.getenv("TRENDCAST_URL", "http://127.0.0.1:8501"))

        def settled():
            page.wait_for_function(
                "() => !document.querySelector('[data-testid=stStatusWidget]') || !document.querySelector('[data-testid=stStatusWidget]').innerText.includes('Running')"
            )
            expect(page.get_by_test_id("stException")).to_have_count(0)

        def goto(i):
            page.get_by_text(NAMES[i], exact=True).first.click()
            expect(
                page.get_by_role("heading", name=HEADINGS[i], exact=True)
            ).to_be_visible()
            expect(page.locator(".js-plotly-plot").first).to_be_visible()
            settled()

        for i, name in enumerate(NAMES):
            goto(i)
            page.get_by_test_id("stMain").evaluate("(el)=>el.scrollTo(0,0)")
            page.wait_for_timeout(750)
            page.screenshot(path=output / (FILES[i] + ".png"), animations="disabled")
            print("PAGE", name, flush=True)
        page.reload()
        goto(0)
        expect(
            page.get_by_role("button", name="Explorer les technologies sélectionnées")
        ).to_be_attached()
        bars = (
            page.locator(".js-plotly-plot").filter(has=page.locator(".barlayer")).first
        )
        mark = bars.locator(".point path").first
        mark.evaluate("(el)=>el.scrollIntoView({block:'center',behavior:'instant'})")
        page.wait_for_timeout(600)
        box = mark.bounding_box()
        page.mouse.move(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
        page.wait_for_timeout(200)
        page.mouse.click(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
        expect(
            page.get_by_text("1 / 20 technologies", exact=False).first
        ).to_be_visible()
        page.get_by_role(
            "button", name="Explorer les technologies sélectionnées"
        ).click()
        expect(
            page.get_by_role("heading", name=HEADINGS[2], exact=True)
        ).to_be_visible()
        page.get_by_role("button", name="Réinitialiser les filtres").click()
        goto(1)
        scatter = (
            page.locator(".js-plotly-plot")
            .filter(has=page.locator(".scatterlayer .point"))
            .first
        )
        scatter.evaluate("(el)=>el.scrollIntoView({block:'center',behavior:'instant'})")
        scatter.hover()
        scatter.locator('[data-attr="dragmode"][data-val="select"]').click()
        field = scatter.locator("rect.nsewdrag").bounding_box()
        page.mouse.move(field["x"] + 2, field["y"] + field["height"] * 0.55)
        page.mouse.down()
        page.mouse.move(
            field["x"] + field["width"] * 0.85,
            field["y"] + field["height"] - 1,
            steps=16,
        )
        page.mouse.up()
        expect(
            page.get_by_text(re.compile(r"· (?:[2-9]|1[0-9]) / 20 technologies"))
        ).to_be_visible()
        page.get_by_role("button", name="Réinitialiser les filtres").click()
        goto(3)
        page.get_by_text(
            "Révéler les valeurs réelles et les erreurs", exact=True
        ).click()
        expect(
            page.get_by_role("heading", name="Concordance réel / prévu")
        ).to_be_visible()
        with page.expect_download() as download:
            page.get_by_test_id("stDownloadButton").get_by_role("button").click()
        assert download.value.suggested_filename == "replay.csv"
        figure = page.locator(".js-plotly-plot").first
        figure.hover()
        with page.expect_download() as png:
            figure.locator(".modebar-btn").filter(has=page.locator("svg")).first.click()
        assert png.value.suggested_filename.endswith(".png")
        page.get_by_role("textbox", name="Rechercher une technologie").fill(
            "aucun-resultat"
        )
        page.get_by_role("textbox", name="Rechercher une technologie").press("Enter")
        expect(
            page.get_by_text("Aucune décision pour ces filtres.", exact=False)
        ).to_be_visible()
        page.get_by_role("button", name="Réinitialiser les filtres").click()
        page.set_viewport_size({"width": 390, "height": 844})
        page.reload()
        expect(
            page.get_by_role("heading", name=HEADINGS[0], exact=True)
        ).to_be_visible()
        assert page.evaluate(
            "document.documentElement.scrollWidth <= window.innerWidth + 2"
        )
        settled()
        assert not faults, faults
        print(
            "PASS six pages, click and rectangle, drill-down, reset, reveal, CSV/PNG, empty state, mobile",
            flush=True,
        )
        browser.close()


if __name__ == "__main__":
    run()
