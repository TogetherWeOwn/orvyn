export const title = "Download lane slot sharing";

const laneSummary = (v) => {
  const keys = Object.keys(v.phase);
  let holding = 0;
  let waiting = 0;
  let abandonedLive = 0;
  let stopped = 0;
  for (const k of keys) {
    const p = v.phase[k];
    if (p === "holding") holding += 1;
    else if (p === "waiting") waiting += 1;
    else if (p === "abandoned") {
      if (v.ttl[k] > 0) abandonedLive += 1;
      else stopped += 1;
    } else if (p === "done") {
      stopped += 1;
    }
  }
  if (holding > 0) return "Holding slots";
  if (abandonedLive > 0) return "Aborted lease expiring";
  if (waiting > 0) return "Waiting for slots";
  return stopped > 0 ? "Finished" : "Idle";
};

export const state = (v) => laneSummary(v);

export const group = (v) => {
  const s = laneSummary(v);
  if (s === "Idle" || s === "Finished") return "quiet";
  if (s === "Aborted lease expiring") return "recovery";
  if (s === "Holding slots") return "active";
  return "queued";
};

export const colors = {
  quiet: "teal",
  queued: "yellow",
  active: "blue",
  recovery: "orange",
};

export const step = (action, from, to) => {
  if (action === "SubmitClaim") return "lane requests slots";
  if (action === "PollGrant") return "slots granted";
  if (action === "PartialRelease") return "partial release";
  if (action === "FinishHolding") return "lane finishes and drops claim";
  if (action === "CancelWaiting") return "waiting lane cancels";
  if (action === "Abandon") return "lane aborts without drop";
  if (action === "Tick") return "clock expires aborted lease";
  if (action === "Renew") return "lane renews lease";
  return action;
};
