import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { chromium } from "playwright-core";

const beaconScript = "https://static.cloudflareinsights.com/beacon.min.js";
const collector = "https://cloudflareinsights.com/cdn-cgi/rum";
const navigationTimeout = 15_000;
const beaconTimeout = 8_000;
const duplicateWindow = 750;

function fixtureOrigin(value) {
  const url = new URL(value);
  if (url.protocol !== "https:" || !/^ts-[a-z0-9-]+\.[a-z0-9-]+\.workers\.dev$/.test(url.hostname) ||
      url.username || url.password || url.port || url.pathname !== "/" || url.search || url.hash) {
    throw new Error("Expected an HTTPS test-site origin on workers.dev");
  }
  return url.origin;
}

function isBeaconScript(url) {
  return url === beaconScript || url.startsWith(beaconScript + "/");
}

function isCollectorPost(request) {
  return request.url() === collector && request.method() === "POST";
}

async function addAccess(context, page, origin, headers, failures) {
  const session = await context.newCDPSession(page);
  // CDP applies these headers per request, including after a redirect. Keep
  // fixture credentials off the Web Analytics script and collector requests.
  session.on("Fetch.requestPaused", async ({ requestId, request }) => {
    try {
      const scoped = new URL(request.url).origin === origin
        ? Object.entries({ ...request.headers, ...headers }).map(([name, value]) => ({ name, value }))
        : undefined;
      await session.send("Fetch.continueRequest", { requestId, headers: scoped });
    } catch {
      failures.push("Could not send fixture Access headers");
    }
  });
  await session.send("Fetch.enable", { patterns: [{ urlPattern: origin + "/*" }] });
}

async function check(browser, origin, accessHeaders, path, expected) {
  const row = { path, expected, failures: [] };
  const context = await browser.newContext({ serviceWorkers: "block" });
  try {
    const page = await context.newPage();
    const headersForCase = expected === 401
      ? { ...accessHeaders, "x-rum-fixture-case": "missing-assertion" }
      : accessHeaders;
    await addAccess(context, page, origin, headersForCase, row.failures);

    const marker = "rum-matrix-" + randomUUID();
    let posts = 0;
    let sentMarker = false;
    const scriptStatuses = [];
    const collectorStatuses = [];
    page.on("request", (request) => {
      if (!isCollectorPost(request)) return;
      posts += 1;
      sentMarker ||= request.postData()?.includes(marker) ?? false;
    });
    page.on("response", (response) => {
      if (isBeaconScript(response.url())) scriptStatuses.push(response.status());
      if (isCollectorPost(response.request())) collectorStatuses.push(response.status());
    });
    page.on("requestfailed", (request) => {
      if (isBeaconScript(request.url()) || isCollectorPost(request)) {
        row.failures.push("Web Analytics request failed: " + request.failure()?.errorText);
      }
    });
    await page.addInitScript(() => {
      globalThis.enforcedCspViolations = [];
      document.addEventListener("securitypolicyviolation", (event) => {
        if (event.disposition === "enforce") {
          globalThis.enforcedCspViolations.push(event.effectiveDirective);
        }
      });
    });

    const target = new URL(path, origin);
    target.searchParams.set("probe", marker);
    const response = await page.goto(target.href, { waitUntil: "load", timeout: navigationTimeout });
    const headers = response.headers();
    row.status = response.status();
    row.reference = headers["x-request-id"] ?? null;
    if (response.url() !== target.href || row.status !== expected ||
        !headers["content-type"]?.startsWith("text/html")) {
      row.failures.push("Unexpected HTML navigation URL, status or content type");
      return row;
    }
    if (!row.reference) row.failures.push("Missing x-request-id");
    if (!headers["content-security-policy"]?.trim()) row.failures.push("Missing enforcing CSP");
    if (expected >= 400) {
      const reference = page.locator("#reference:visible");
      row.displayedReference = await reference.count() === 1
        ? (await reference.textContent()).trim() : null;
      if (!row.displayedReference || row.displayedReference !== row.reference) {
        row.failures.push("Visible error reference does not match x-request-id");
      }
    }
    row.beaconScripts = await page.locator("script[data-cf-beacon]").count();
    if (row.beaconScripts !== 1) row.failures.push("Expected exactly one Web Analytics script tag");

    // The real beacon can send its page view when the document becomes hidden.
    const foreground = await context.newPage();
    await foreground.bringToFront();
    if (!collectorStatuses.length && row.beaconScripts) {
      await page.waitForResponse((response) => isCollectorPost(response.request()),
        { timeout: beaconTimeout }).catch((error) => {
        if (error.name !== "TimeoutError") throw error;
      });
    }
    // Leave the hidden page alive long enough to catch duplicate sends.
    await delay(duplicateWindow);
    row.cspViolations = await page.evaluate(() => globalThis.enforcedCspViolations);
    row.scriptStatuses = scriptStatuses;
    row.collectorPosts = posts;
    row.collectorStatuses = collectorStatuses;
    if (!scriptStatuses.includes(200)) row.failures.push("Web Analytics script did not load");
    if (posts !== 1 || collectorStatuses.length !== 1 || collectorStatuses[0] !== 204) {
      row.failures.push("Expected exactly one Web Analytics POST with HTTP 204");
    }
    if (row.cspViolations.length) row.failures.push("Browser reported an enforcing CSP violation");
    if (sentMarker) row.failures.push("Web Analytics POST contained the probe query value");
    return row;
  } catch (error) {
    // Playwright diagnostics can include request details. Keep proof output credential-free.
    row.failures.push("Browser check failed: " + error.name);
    return row;
  } finally {
    await context.close();
  }
}

async function main() {
  if (process.argv.length !== 3) {
    throw new Error("Usage: npm run check -- https://<test-site>.<account>.workers.dev");
  }
  let origin;
  try {
    origin = fixtureOrigin(process.argv[2]);
  } catch {
    throw new Error("Expected an HTTPS test-site origin on workers.dev");
  }
  const { CF_ACCESS_CLIENT_ID, CF_ACCESS_CLIENT_SECRET } = process.env;
  if (!CF_ACCESS_CLIENT_ID || !CF_ACCESS_CLIENT_SECRET) {
    throw new Error("Set CF_ACCESS_CLIENT_ID and CF_ACCESS_CLIENT_SECRET for the fixture");
  }
  const headers = {
    "CF-Access-Client-Id": CF_ACCESS_CLIENT_ID,
    "CF-Access-Client-Secret": CF_ACCESS_CLIENT_SECRET,
  };
  const results = [];
  const browser = await chromium.launch();
  try {
    for (const mount of ["", "/downloads"]) {
      results.push(await check(browser, origin, headers, mount + "/", 200));
      results.push(await check(browser, origin, headers, mount + "/", 401));
      results.push(await check(browser, origin, headers, mount + "/missing-rum-matrix-page", 404));
    }
  } finally {
    await browser.close();
  }
  const passed = results.filter((row) => row.failures.length === 0).length;
  console.log(JSON.stringify({ origin, passed, total: results.length, results }, null, 2));
  if (passed !== results.length) process.exitCode = 1;
}

main().catch((error) => {
  console.error(error.name === "Error" ? error.message.split("\n")[0] : error.name);
  process.exitCode = 1;
});
