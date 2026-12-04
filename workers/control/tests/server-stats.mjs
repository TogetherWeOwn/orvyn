import assert from "node:assert/strict";

export async function checkServerStats(api, sql) {
  const settings = await api("/api/settings");
  const sharedHost = "shared-stats.fixture.invalid";
  const longHost = "long-stats.fixture.invalid";
  const emptyHost = "empty-stats.fixture.invalid";
  const spareHosts = Array.from({ length: 4 }, (_, i) => `spare-stats-${i}.fixture.invalid`);
  const providers = [
    [sharedHost.toUpperCase(), 563, 100],
    [sharedHost, 119, 200],
    [longHost, 563, 0],
    [emptyHost, 563, Number.MAX_SAFE_INTEGER],
    ...spareHosts.map((host) => [host, 563, 0]),
  ];
  const save = (servers) => api("/api/settings", {
    method: "PUT", body: JSON.stringify({ ...settings, servers }),
  });
  const read = () => api("/api?mode=server_stats");
  await save([]);
  assert.deepEqual(await read(), { total: 0, month: 0, week: 0, day: 0, servers: {} });
  await save(providers.map(([host, port, quota_starting_bytes]) => ({
    host, port, enabled: false, connections: 1, transport: { mode: "direct_tls" },
    policy: { quota_bytes: 1000, quota_starting_bytes },
  })));

  const now = new Date();
  const today = Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate()) / 1000;
  const monthStart = Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1) / 1000;
  const daySeconds = 86400;
  const date = (daysAgo) => new Date((today - daysAgo * daySeconds) * 1000).toISOString().slice(0, 10);
  const transfer = (host, port, daysAgo, bytes, tried, failed) => sql(
    "INSERT INTO server_transfer_daily VALUES (?, ?, ?, ?, ?, ?)",
    [host, port, today - daysAgo * daySeconds, bytes, tried, failed],
  );
  await transfer(sharedHost, 563, 0, 30, 5, 2);
  await transfer(sharedHost, 563, 60, 70, 7, 3);
  await transfer(sharedHost, 119, 0, 60, 6, 1);
  await transfer("unconfigured-stats.fixture.invalid", 563, 0, 900, 9, 9);
  await sql(
    "INSERT INTO server_quota_reset VALUES (?, 119, unixepoch(?, 'unixepoch', '-1 month'), 1000)",
    [sharedHost, monthStart],
  );
  await sql(
    `WITH RECURSIVE days(n) AS (VALUES(0) UNION ALL SELECT n + 1 FROM days WHERE n < 366)
     INSERT INTO server_transfer_daily SELECT ?, 563, ? - n * 86400, 1, 2, 0 FROM days`,
    [longHost, today],
  );

  const monthDays = now.getUTCDate();
  const weekDays = (now.getUTCDay() + 6) % 7 + 1;
  const entry = (total, month, week, day, quota_used, days = []) => ({
    total, month, week, day, quota: 1000, quota_used,
    daily: Object.fromEntries(days.map(([offset, bytes]) => [date(offset), bytes])),
    articles_tried: Object.fromEntries(days.map(([offset, , tried]) => [date(offset), tried])),
    articles_failed: Object.fromEntries(days.map(([offset, , , failed]) => [date(offset), failed])),
  });
  const first = `${sharedHost}:563`;
  const servers = {
    [first]: entry(100, 30, 30, 30, 130, [[0, 30, 5, 2], [60, 70, 7, 3]]),
    [`${sharedHost}:119`]: entry(60, 60, 60, 60, 260, [[0, 60, 6, 1]]),
    [longHost]: entry(367, monthDays, weekDays, 1, monthDays,
      Array.from({ length: 366 }, (_, i) => [i, 1, 2, 0])),
    [emptyHost]: entry(0, 0, 0, 0, Number.MAX_SAFE_INTEGER),
    ...Object.fromEntries(spareHosts.map((host) => [host, entry(0, 0, 0, 0, 0)])),
  };
  const expect = async (total, sinceToday) => assert.deepEqual(await read(), {
    total: total + 60 + 367,
    month: sinceToday + 60 + monthDays,
    week: sinceToday + 60 + weekDays,
    day: sinceToday + 60 + 1,
    servers,
  });
  await expect(100, 30);

  await api("/api/server-stats/reset", {
    method: "POST", body: JSON.stringify({ host: sharedHost, port: 563 }),
  });
  servers[first] = entry(0, 0, 0, 0, 130, [[0, 0, 0, 0]]);
  await expect(0, 0);

  await api(`/api?mode=reset_quota&value=${sharedHost}&port=563`, { method: "POST" });
  servers[first].quota_used = 0;
  await expect(0, 0);

  const update = (bytes, tried, failed) => sql(
    "UPDATE server_transfer_daily SET bytes = ?, tried = ?, failed = ? WHERE host = ? AND port = 563 AND day = ?",
    [bytes, tried, failed, sharedHost, today],
  );
  await update(49, 8, 3);
  servers[first] = entry(19, 19, 19, 19, 19, [[0, 19, 3, 1]]);
  await expect(19, 19);
  await update(20, 2, 1);
  servers[first] = entry(0, 0, 0, 0, 0, [[0, 0, 0, 0]]);
  await expect(0, 0);
}
