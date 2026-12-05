import { createHash, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { chromium } from "playwright-core";

const beaconScript = "https://static.cloudflareinsights.com/beacon.min.js";
const collector = "https://cloudflareinsights.com/cdn-cgi/rum";
const navigationTimeout = 15_000;
const beaconTimeout = 8_000;
const duplicateWindow = 750;
// An idle visible dashboard (empty queue, no dialog) polls /api/jobs at most this often.
const idlePollWindow = 60_000;
const idlePollLimit = 6;
// The fixture keeps the default 3 s refresh interval: a mutation refreshes at once and the
// next poll follows one interval later, so both land inside this bound, which stays below
// the 10 s idle cadence.
const fastPollBound = 8_000;
// Keep these in sync with fixture-job.sql. The common marker also catches
// the fixture's output name and any identifier embedded in a URL.
const fixture = {
  marker: "rumproof",
  id: "job-rumproofjob00000000001",
  name: "rumproof-job-title",
  activity: "rumproof-finished",
  file: "rumproof-file.bin",
};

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
  return session;
}

async function collectorBody(session, requestId, request) {
  try {
    // Chromium can omit the body from the request event for a Blob beacon.
    const body = request.postData ?? (await session.send("Network.getRequestPostData", { requestId })).postData;
    return JSON.stringify(JSON.parse(body));
  } catch {
    return null;
  }
}

async function checkJobFlow(page, fixtureKey, target, flow) {
  const signIn = page.getByRole("form", { name: "Unlock dashboard" });
  await signIn.getByLabel("API key").fill(fixtureKey);
  await signIn.getByRole("button", { name: "Unlock dashboard" }).click();
  const nav = page.getByRole("navigation", { name: "Dashboard" });
  const queue = page.getByRole("heading", { name: "Download queue", exact: true });
  await queue.waitFor();
  flow.unlocked = true;

  await nav.getByRole("link", { name: "History" }).click();
  await page.waitForURL(target.href + "#history");
  const job = page.locator(`#history-rows tr[data-id="${fixture.id}"]`)
    .filter({ hasText: fixture.name });
  await job.locator('button[data-action="details"]').click();
  const details = page.getByRole("dialog", { name: fixture.name, exact: true });
  await details.locator("#job-history-events").getByText(fixture.activity, { exact: false }).waitFor();
  await details.locator("#job-history-files").getByText(fixture.file, { exact: true }).waitFor();
  flow.detailsLoaded = true;

  await details.getByRole("button", { name: "Close", exact: true }).click();
  await details.waitFor({ state: "hidden" });
  await job.waitFor();
  await page.goBack();
  await page.waitForURL(target.href);
  await queue.waitFor();
  flow.returnedToQueue = true;
  await checkPollCadence(page, flow);
}

function isJobsPoll(request) {
  return new URL(request.url()).pathname.endsWith("/api/jobs");
}

async function waitFor(condition, timeout, message) {
  const deadline = performance.now() + timeout;
  while (!condition()) {
    if (performance.now() > deadline) throw new Error(message);
    await delay(100);
  }
}

// Counts /api/jobs polls from a settled, empty, visible queue, then checks that a user
// mutation returns to the saved refresh interval within one tick.
async function checkPollCadence(page, flow) {
  const times = [];
  const record = (request) => { if (isJobsPoll(request)) times.push(performance.now()); };
  page.on("request", record);
  try {
    // The poll after the last click is still fast; the next one is the first idle-paced poll.
    await waitFor(() => times.length >= 2, 30_000, "dashboard stopped polling");
    const start = times[1];
    await waitFor(() => performance.now() >= start + idlePollWindow, idlePollWindow + 5_000, "poll window");
    flow.idlePolls = times.filter((time) => time >= start && time < start + idlePollWindow).length;

    for (const label of ["pause", "resume"]) {
      const mark = times.length;
      const clicked = performance.now();
      await page.locator("#queue-pause").click();
      await waitFor(() => times.slice(mark).filter((time) => time - clicked < fastPollBound).length >= 2,
        fastPollBound + 2_000, "no fast poll after " + label);
      flow[label + "FastPolls"] = times.slice(mark).filter((time) => time - clicked < fastPollBound).length;
      // Let the paused state settle before reverting the fixture.
      await delay(500);
    }
  } finally {
    page.off("request", record);
    // A failure between the two clicks must not leave the fixture queue paused.
    const toggle = page.locator("#queue-pause");
    if ((await toggle.textContent().catch(() => ""))?.trim() === "Resume queue") {
      await toggle.click().catch(() => {});
    }
  }
}

async function checkAssets(responses, failures) {
  const assets = {};
  for (const [extension, response] of Object.entries(responses)) {
    const url = new URL(response.url());
    const filename = url.pathname.split("/").pop();
    const digest = createHash("sha256").update(await response.body()).digest("hex");
    const cacheControl = response.headers()["cache-control"];
    if (response.status() !== 200 || url.search ||
        filename !== `app.${digest.slice(0, 16)}.${extension}` ||
        cacheControl !== "private, max-age=31536000, immutable") {
      failures.push(`Dashboard ${extension} asset is not immutable and content-fingerprinted`);
    }
    assets[extension] = { filename, sha256: digest };
  }
  if (!assets.css || !assets.js) failures.push("Missing dashboard script or stylesheet response");
  return assets;
}

async function check(browser, origin, accessHeaders, fixtureKey, path, expected) {
  const row = { path, expected, failures: [] };
  const context = await browser.newContext({ serviceWorkers: "block" });
  try {
    const page = await context.newPage();
    page.setDefaultTimeout(navigationTimeout);
    const headersForCase = expected === 401
      ? { ...accessHeaders, "x-rum-fixture-case": "missing-assertion" }
      : accessHeaders;
    const session = await addAccess(context, page, origin, headersForCase, row.failures);

    const marker = "rum-matrix-" + randomUUID();
    let posts = 0;
    let documents = 0;
    const assetResponses = {};
    const collectorBodies = [];
    const scriptStatuses = [];
    const collectorStatuses = [];
    session.on("Network.requestWillBeSent", ({ requestId, request }) => {
      if (request.url === collector && request.method === "POST") {
        collectorBodies.push(collectorBody(session, requestId, request));
      }
    });
    await session.send("Network.enable");
    page.on("request", (request) => {
      if (request.isNavigationRequest() && request.frame() === page.mainFrame()) documents += 1;
      if (isCollectorPost(request)) posts += 1;
    });
    page.on("response", (response) => {
      if (isBeaconScript(response.url())) scriptStatuses.push(response.status());
      if (isCollectorPost(response.request())) collectorStatuses.push(response.status());
      const url = new URL(response.url());
      const asset = /^app\.[^/]+\.(css|js)$/.exec(url.pathname.slice(path.length));
      if (expected === 200 && url.origin === origin && url.pathname.startsWith(path) && asset) {
        assetResponses[asset[1]] = response;
      }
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
    row.initialCollectorPosts = posts;
    row.initialCollectorStatuses = [...collectorStatuses];
    if (posts !== 1 || collectorStatuses.length !== 1 || collectorStatuses[0] !== 204) {
      row.failures.push("Expected exactly one initial Web Analytics POST with HTTP 204");
    }

    if (expected === 200) {
      row.jobFlow = {};
      await page.bringToFront();
      try {
        await checkJobFlow(page, fixtureKey, target, row.jobFlow);
      } catch (error) {
        row.failures.push("Authenticated job flow failed: " + error.name);
      }
      if (documents !== 1) row.failures.push("Job flow loaded an additional dashboard document");
      if (row.jobFlow.idlePolls > idlePollLimit) {
        row.failures.push(`Idle dashboard made ${row.jobFlow.idlePolls} /api/jobs requests in 60 s (limit ${idlePollLimit})`);
      }
      for (const label of ["pause", "resume"]) {
        if (!(row.jobFlow[label + "FastPolls"] >= 2)) row.failures.push(`No fast poll cadence after ${label}`);
      }
      row.assets = await checkAssets(assetResponses, row.failures);
      // Flush anything the beacon buffered during the authenticated flow.
      await foreground.bringToFront();
      await delay(duplicateWindow);
    }
    row.cspViolations = await page.evaluate(() => globalThis.enforcedCspViolations);
    row.scriptStatuses = scriptStatuses;
    row.collectorPosts = posts;
    row.collectorStatuses = collectorStatuses;
    if (!scriptStatuses.includes(200)) row.failures.push("Web Analytics script did not load");
    if (collectorStatuses.length !== posts || collectorStatuses.some((status) => status !== 204)) {
      row.failures.push("A Web Analytics POST did not return HTTP 204");
    }
    if (row.cspViolations.length) row.failures.push("Browser reported an enforcing CSP violation");
    const payloads = await Promise.all(collectorBodies);
    row.inspectedCollectorBodies = payloads.filter((payload) => payload !== null).length;
    if (row.inspectedCollectorBodies !== posts || payloads.length !== posts) {
      row.failures.push("Could not inspect every Web Analytics POST body");
    }
    if (payloads.some((payload) => payload?.includes(marker))) {
      row.failures.push("Web Analytics POST contained the probe query value");
    }
    if (expected === 200 && payloads.some((payload) => payload?.includes(fixture.marker))) {
      row.failures.push("Web Analytics POST contained a fixture job identifier");
    }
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
  const { CF_ACCESS_CLIENT_ID, CF_ACCESS_CLIENT_SECRET, RUM_FIXTURE_API_KEY } = process.env;
  if (!CF_ACCESS_CLIENT_ID || !CF_ACCESS_CLIENT_SECRET || !RUM_FIXTURE_API_KEY) {
    throw new Error("Set CF_ACCESS_CLIENT_ID, CF_ACCESS_CLIENT_SECRET and RUM_FIXTURE_API_KEY for the fixture");
  }
  const headers = {
    "CF-Access-Client-Id": CF_ACCESS_CLIENT_ID,
    "CF-Access-Client-Secret": CF_ACCESS_CLIENT_SECRET,
  };
  const results = [];
  const browser = await chromium.launch();
  try {
    for (const mount of ["", "/downloads"]) {
      results.push(await check(browser, origin, headers, RUM_FIXTURE_API_KEY, mount + "/", 200));
      results.push(await check(browser, origin, headers, RUM_FIXTURE_API_KEY, mount + "/", 401));
      results.push(await check(browser, origin, headers, RUM_FIXTURE_API_KEY, mount + "/missing-rum-matrix-page", 404));
    }
  } finally {
    await browser.close();
  }
  const [root, mounted] = results.filter((row) => row.expected === 200);
  if (root.assets && mounted.assets &&
      ["js", "css"].some((extension) => root.assets[extension]?.sha256 !== mounted.assets[extension]?.sha256)) {
    mounted.failures.push("Dashboard asset digests differ between mounts");
  }
  const passed = results.filter((row) => row.failures.length === 0).length;
  console.log(JSON.stringify({ origin, passed, total: results.length, results }, null, 2));
  if (passed !== results.length) process.exitCode = 1;
}

main().catch((error) => {
  console.error(error.name === "Error" ? error.message.split("\n")[0] : error.name);
  process.exitCode = 1;
});
