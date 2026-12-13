"""Screenshot the dashboard's 2027 tab, local or live.

    uv run --with playwright python scripts/screenshot.py out.png            # local, port 8501
    uv run --with playwright python scripts/screenshot.py out.png --live     # bigfun-dashboard.streamlit.app

Waits for the glance tables to draw (Streamlit renders after the page loads).
The live app sits inside an iframe and can take a minute to wake or redeploy.
First run only: uv run --with playwright playwright install chromium
"""
import asyncio
import sys

from playwright.async_api import async_playwright

LOCAL = "http://localhost:8501"
LIVE = "https://bigfun-dashboard.streamlit.app"
MARKER = "Where the couples went"


async def main(out, url):
    async with async_playwright() as p:
        browser = await p.chromium.launch()
        page = await browser.new_page(viewport={"width": 1400, "height": 2600})
        await page.goto(url, wait_until="networkidle")
        for _ in range(90):
            frame = next((f for f in page.frames if "/~/+/" in f.url), page.main_frame)
            if await frame.locator(f"text={MARKER}").count():
                break
            await page.wait_for_timeout(2000)
        else:
            sys.exit(f"'{MARKER}' never appeared at {url}")
        await page.wait_for_timeout(3000)
        await page.screenshot(path=out)
        await browser.close()
    print(out)


if __name__ == "__main__":
    args = sys.argv[1:]
    if not args:
        sys.exit(__doc__)
    asyncio.run(main(args[0], LIVE if "--live" in args else LOCAL))
