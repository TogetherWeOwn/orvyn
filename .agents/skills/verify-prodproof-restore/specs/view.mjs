export const title = "Prodproof settings restore protocol";

export const state = (v) => {
  if (!v.paused) {
    if (v.cfgVal === "fixture") return "Queue running with fixture";
    if (v.jIntent || v.jApplied) return "Queue running, journal unproven";
    if (v.cfgPut.stage !== "none" && v.cfgPut.rev === v.rev) return "Queue running, late fixture write valid";
    return "Queue resumed on baseline";
  }
  if (v.pc === "cfg_ready") return "Queue paused, ready to configure";
  if (v.pc === "cfg_sent") return "Configure PUT in flight";
  if (v.pc === "running") return "Fixture active, queue paused";
  if (v.pc === "r_confirm") return "Old confirm read";
  if (v.pc === "r_get" || v.pc === "r_put") return "Restoring baseline";
  if (v.pc === "r_readback") return "Reading baseline back";
  if (v.pc === "stopped") return "Stayed paused for recover";
  if (v.pc === "done") return "Done, operator pause kept";
  if (v.jIntent || v.jApplied) return "Restore pending, queue paused";
  return "Baseline confirmed, ready to resume";
};

export const group = (v) => {
  if (!v.paused) return "Resumed";
  if (v.pc === "cfg_ready" || v.pc === "cfg_sent" || v.pc === "running") return "Configure";
  return "Restore";
};

export const colors = {
  Configure: "blue",
  Restore: "yellow",
  Resumed: "teal",
};

export const step = (action, from, to) => {
  const map = {
    ConfigureSend: "send fixture PUT",
    CfgPutPassRevCheck: "delayed fixture PUT passes 412 check",
    ConfigureCommitOk: "fixture PUT commits",
    ConfigureCommitReplyLost: "fixture PUT commits, reply lost",
    ConfigureReject4xx: "fixture PUT rejected 4xx",
    ConfigureTimeoutDelayed: "fixture PUT times out in flight",
    ConfigureDrop: "fixture PUT dropped",
    RunEnterRestore: "run enters restore",
    LateCfgPutCommit: "delayed fixture PUT lands",
    LateCfgPutReject: "delayed fixture PUT rejected",
    RestoreStartPre341Confirm: "confirm with GET",
    RestoreStartWrite: "begin baseline write",
    RestoreStartSkip: "skip restore write",
    Pre341ConfirmOk: "confirm GET returns",
    Pre341ConfirmFail: "confirm GET fails",
    RestoreGetOk: "read current settings",
    RestoreGetFail: "settings read fails",
    RestorePutCommitOk: to.pc === "r_readback" ? "baseline PUT commits" : "baseline PUT keeps old revision",
    RestorePutCommitReplyLost: "baseline PUT commits, reply lost",
    RestorePutReject: "baseline PUT rejected 412/409/423",
    RestorePutDelayOrDrop: "baseline PUT times out",
    LateResPutResolve: "delayed baseline PUT settles",
    RestoreReadbackMatch: "readback matches baseline",
    RestoreReadbackJournalFail: "journal write fails after readback",
    RestoreReadbackMismatch: "readback sees non-baseline",
    RestoreReadbackFail: "readback GET fails",
    RestoreKeepPaused: "leave queue paused",
    RestoreResumeOk: "resume queue",
    RestoreResumeReplyLost: "resume commits, reply lost",
    RestoreResumeFail: "resume fails",
    RestoreOperatorPausedSkip: "keep operator pause",
    ToggleSettingsLock: "settings lock toggles",
    ConcurrentOwnedDrift: "owned settings drift",
    RecoverRestart: "recover restarts",
    Done: null,
    BoundStutter: null,
  };
  return action in map ? map[action] : action;
};
