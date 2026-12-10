const { chromium } = require(process.env.M8_PLAYWRIGHT_MODULE);

async function main() {
  const url = process.env.M8_MARQUEZ_UI_URL;
  const output = process.env.M8_LINEAGE_SCREENSHOT;
  if (!url || !output) throw new Error("UI URL and screenshot output are required");
  const browser = await chromium.launch({ headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 1600, height: 1100 }, deviceScaleFactor: 1 });
    const namespace = "dataforge_m8_ci_fixture";
    const job = "dataforge_daily_platform.dbt_candidate_build";
    const lineageUrl = `${url.replace(/\/$/, "")}/lineage/job/${encodeURIComponent(namespace)}/${encodeURIComponent(job)}`;
    const graphResponse = page.waitForResponse(
      response => response.url().includes("/api/v1/lineage") && response.status() === 200,
      { timeout: 45000 }
    );
    await page.goto(lineageUrl, { waitUntil: "domcontentloaded", timeout: 45000 });
    const graph = await (await graphResponse).json();
    if (!Array.isArray(graph.graph) || graph.graph.length < 2) throw new Error("Marquez returned an empty lineage graph");
    await page.locator("svg text").filter({ hasText: "bronze_orders" }).first().waitFor({ state: "visible", timeout: 45000 });
    await page.locator("svg text").filter({ hasText: "candidate_daily" }).first().waitFor({ state: "visible", timeout: 45000 });
    await page.waitForTimeout(1000); // Let the graph's fit-to-content animation finish.
    const title = await page.title();
    if (!/Marquez/i.test(title)) throw new Error(`Expected the Marquez UI, received title ${title}`);
    await page.evaluate(() => {
      const banner = document.createElement("div");
      banner.textContent = "CI_FIXTURE lineage — synthetic local Postgres; no live GCP";
      banner.setAttribute("data-m8-fixture-label", "true");
      Object.assign(banner.style, {
        position: "fixed", top: "0", left: "0", right: "0", zIndex: "2147483647",
        padding: "10px 16px", background: "#123047", color: "#fff",
        font: "600 16px sans-serif", textAlign: "center", boxShadow: "0 2px 8px #0006"
      });
      document.body.prepend(banner);
      document.body.style.paddingTop = "42px";
    });
    await page.screenshot({ path: output, fullPage: true });
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  process.stderr.write(`${error.name}: ${error.message}\n`);
  process.exit(1);
});
