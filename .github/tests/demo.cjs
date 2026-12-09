const assert = require("node:assert/strict");
const { mkdir } = require("node:fs/promises");
const { chromium } = require("playwright");

const url = "http://localhost:8080/demo/index.html";
const screenshots = ".local/demo-screenshots";

async function expectState(page, message, balance, operations) {
  await page.waitForFunction(text => document.querySelector("#status").textContent.includes(text), message);
  assert.equal(await page.locator("#balance").textContent(), balance);
  assert.equal(await page.locator("#history li").count(), operations);
}

async function main() {
  await mkdir(screenshots, { recursive: true });
  const browser = await chromium.launch();
  try {
    const desktop = await browser.newPage({ viewport: { width: 1200, height: 850 } });
    const pageErrors = [];
    desktop.on("pageerror", error => pageErrors.push(error.message));
    assert.equal((await desktop.goto(url)).status(), 200);
    await desktop.getByRole("button", { name: "Два списания по 80" }).click();
    await expectState(desktop, "Прошло одно списание", "20", 2);
    const debit = desktop.locator("#history li").first();
    await debit.locator("summary").click();
    assert.equal(await debit.locator("code").isVisible(), true);
    assert.match(await debit.locator("code").textContent(), /^[0-9a-f-]{36}$/);
    await desktop.screenshot({ path: `${screenshots}/desktop.png`, fullPage: true });

    await desktop.getByRole("button", { name: "Повторить запрос на 30" }).click();
    await expectState(desktop, "содержат один ID операции", "70", 2);

    // Let the server commit a real debit, then drop the response before it reaches the page.
    let sentKey;
    await desktop.route("**/redemptions", async route => {
      sentKey = route.request().headers()["idempotency-key"];
      const response = await route.fetch();
      assert.equal(response.status(), 200);
      await route.abort("failed");
    }, { times: 1 });
    await desktop.getByRole("button", { name: "Списать", exact: true }).click();
    await expectState(desktop, "Связь с API прервалась", "70", 2);
    const retry = desktop.waitForRequest(request => request.url().endsWith("/redemptions"));
    await desktop.getByRole("button", { name: "Списать", exact: true }).click();
    assert.ok(sentKey);
    assert.equal((await retry).headers()["idempotency-key"], sentKey);
    await expectState(desktop, "Списано 30", "40", 3);
    assert.deepEqual(pageErrors, []);

    const mobile = await browser.newPage({
      viewport: { width: 360, height: 760 }, isMobile: true, hasTouch: true
    });
    await mobile.goto(url);
    await mobile.getByRole("button", { name: "Выпустить карту" }).click();
    await expectState(mobile, "Карта выпущена", "100", 1);
    assert.equal(await mobile.evaluate(() => document.documentElement.scrollWidth), 360);
    await mobile.screenshot({ path: `${screenshots}/mobile.png`, fullPage: true });
  } finally {
    await browser.close();
  }
}

main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
