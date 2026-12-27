-------------------------- MODULE ProdproofRestore --------------------------
EXTENDS Naturals

CONSTANTS
    Mode,
    NoOpKeepsRev,
    AtomicJournal,
    CheckRevBump,
    MaxRev,
    MaxRestarts,
    AllowDisturb,
    BothPauseModes

VARIABLES
    cfgVal,
    rev,
    paused,
    locked,
    cfgPut,
    resPut,
    jIntent,
    jApplied,
    jPausedByRun,
    mIntent,
    mApplied,
    runPaused,
    pc,
    readRev,
    restarts

vars == <<cfgVal, rev, paused, locked, cfgPut, resPut,
          jIntent, jApplied, jPausedByRun, mIntent, mApplied,
          runPaused, pc, readRev, restarts>>

NoPut == [stage |-> "none", rev |-> 0]
Put(s, r) == [stage |-> s, rev |-> r]

PutStates ==
    {NoPut} \cup [stage : {"before_check", "before_cas"}, rev : 1..MaxRev]

PCs ==
    {"cfg_ready", "cfg_sent", "running",
     "r_enter", "r_confirm", "r_get", "r_put", "r_readback", "r_resume",
     "stopped", "done"}

SettingsUnprovenMem ==
    IF Mode = "post341" THEN (mIntent \/ mApplied) ELSE mApplied

NextRev(newVal) ==
    IF NoOpKeepsRev /\ newVal = cfgVal THEN rev ELSE rev + 1

Init ==
    /\ cfgVal = "baseline"
    /\ rev = 1
    /\ paused = TRUE
    /\ locked = FALSE
    /\ cfgPut = NoPut
    /\ resPut = NoPut
    /\ jIntent = FALSE
    /\ jApplied = FALSE
    /\ mIntent = FALSE
    /\ mApplied = FALSE
    /\ jPausedByRun \in (IF BothPauseModes THEN {TRUE, FALSE} ELSE {TRUE})
    /\ runPaused = jPausedByRun
    /\ pc = "cfg_ready"
    /\ readRev = 1
    /\ restarts = 0

ConfigureSend ==
    /\ pc = "cfg_ready"
    /\ jIntent' = TRUE
    /\ mIntent' = TRUE
    /\ readRev' = rev
    /\ cfgPut' = Put("before_check", rev)
    /\ pc' = "cfg_sent"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, resPut, jApplied, mApplied, jPausedByRun, runPaused, restarts>>

CfgPutPassRevCheck ==
    /\ cfgPut.stage = "before_check"
    /\ cfgPut.rev = rev
    /\ cfgPut' = Put("before_cas", rev)
    /\ UNCHANGED <<cfgVal, rev, paused, locked, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, pc, readRev, restarts>>

ConfigureCommitOk ==
    /\ pc = "cfg_sent"
    /\ cfgPut.stage # "none"
    /\ ~locked
    /\ cfgPut.rev = rev
    /\ NextRev("fixture") <= MaxRev
    /\ cfgVal' = "fixture"
    /\ rev' = NextRev("fixture")
    /\ cfgPut' = NoPut
    /\ IF CheckRevBump /\ NextRev("fixture") = rev
       THEN /\ pc' = "r_enter"
            /\ UNCHANGED <<jApplied, jIntent, mApplied, mIntent>>
       ELSE /\ jApplied' = TRUE
            /\ jIntent' = FALSE
            /\ mApplied' = TRUE
            /\ mIntent' = FALSE
            /\ pc' = "running"
    /\ UNCHANGED <<paused, locked, resPut, jPausedByRun, runPaused, readRev, restarts>>

ConfigureCommitReplyLost ==
    /\ pc = "cfg_sent"
    /\ cfgPut.stage # "none"
    /\ ~locked
    /\ cfgPut.rev = rev
    /\ NextRev("fixture") <= MaxRev
    /\ cfgVal' = "fixture"
    /\ rev' = NextRev("fixture")
    /\ cfgPut' = NoPut
    /\ pc' = "r_enter"
    /\ UNCHANGED <<paused, locked, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

ConfigureReject4xx ==
    /\ pc = "cfg_sent"
    /\ cfgPut.stage # "none"
    /\ (locked \/ cfgPut.rev # rev)
    /\ cfgPut' = NoPut
    /\ jIntent' = FALSE
    /\ mIntent' = FALSE
    /\ pc' = "r_enter"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, resPut, jApplied, mApplied, jPausedByRun, runPaused, readRev, restarts>>

ConfigureTimeoutDelayed ==
    /\ pc = "cfg_sent"
    /\ cfgPut.stage # "none"
    /\ pc' = "r_enter"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

ConfigureDrop ==
    /\ pc = "cfg_sent"
    /\ cfgPut.stage # "none"
    /\ cfgPut' = NoPut
    /\ pc' = "r_enter"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RunEnterRestore ==
    /\ pc = "running"
    /\ pc' = "r_enter"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

LateCfgPutCommit ==
    /\ pc # "cfg_sent"
    /\ cfgPut.stage # "none"
    /\ ~locked
    /\ cfgPut.rev = rev
    /\ NextRev("fixture") <= MaxRev
    /\ cfgVal' = "fixture"
    /\ rev' = NextRev("fixture")
    /\ cfgPut' = NoPut
    /\ UNCHANGED <<paused, locked, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, pc, readRev, restarts>>

LateCfgPutReject ==
    /\ pc # "cfg_sent"
    /\ cfgPut.stage # "none"
    /\ (locked \/ cfgPut.rev # rev)
    /\ cfgPut' = NoPut
    /\ UNCHANGED <<cfgVal, rev, paused, locked, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, pc, readRev, restarts>>

RestoreStartPre341Confirm ==
    /\ Mode = "pre341"
    /\ pc = "r_enter"
    /\ mIntent /\ ~mApplied
    /\ pc' = "r_confirm"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestoreStartWrite ==
    /\ pc = "r_enter"
    /\ SettingsUnprovenMem
    /\ pc' = "r_get"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestoreStartSkip ==
    /\ pc = "r_enter"
    /\ ~mIntent /\ ~mApplied
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

Pre341ConfirmOk ==
    /\ Mode = "pre341"
    /\ pc = "r_confirm"
    /\ jApplied' = (cfgVal = "fixture")
    /\ jIntent' = FALSE
    /\ mApplied' = (cfgVal = "fixture")
    /\ mIntent' = FALSE
    /\ pc' = IF cfgVal = "fixture" THEN "r_get" ELSE "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jPausedByRun, runPaused, readRev, restarts>>

Pre341ConfirmFail ==
    /\ Mode = "pre341"
    /\ pc = "r_confirm"
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestoreGetOk ==
    /\ pc = "r_get"
    /\ readRev' = rev
    /\ pc' = "r_put"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, restarts>>

RestoreGetFail ==
    /\ pc = "r_get"
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestorePutCommitOk ==
    /\ pc = "r_put"
    /\ ~locked
    /\ readRev = rev
    /\ NextRev("baseline") <= MaxRev
    /\ cfgVal' = "baseline"
    /\ rev' = NextRev("baseline")
    /\ pc' = IF CheckRevBump /\ NextRev("baseline") = readRev THEN "r_resume" ELSE "r_readback"
    /\ UNCHANGED <<paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestorePutCommitReplyLost ==
    /\ pc = "r_put"
    /\ ~locked
    /\ readRev = rev
    /\ NextRev("baseline") <= MaxRev
    /\ cfgVal' = "baseline"
    /\ rev' = NextRev("baseline")
    /\ pc' = "r_resume"
    /\ UNCHANGED <<paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestorePutReject ==
    /\ pc = "r_put"
    /\ (locked \/ readRev # rev)
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestorePutDelayOrDrop ==
    /\ pc = "r_put"
    /\ resPut.stage = "none"
    /\ \E nextPut \in (IF AllowDisturb THEN {NoPut, Put("before_check", readRev), Put("before_cas", readRev)} ELSE {NoPut}) :
        /\ (nextPut.stage # "before_cas" \/ readRev = rev)
        /\ resPut' = nextPut
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

LateResPutResolve ==
    /\ resPut.stage # "none"
    /\ IF ~locked /\ resPut.rev = rev /\ NextRev("baseline") <= MaxRev
       THEN /\ cfgVal' = "baseline"
            /\ rev' = NextRev("baseline")
            /\ resPut' = NoPut
       ELSE /\ resPut' = NoPut
            /\ UNCHANGED <<cfgVal, rev>>
    /\ UNCHANGED <<paused, locked, cfgPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, pc, readRev, restarts>>

RestoreReadbackMatch ==
    /\ pc = "r_readback"
    /\ cfgVal = "baseline"
    /\ jApplied' = FALSE
    /\ mApplied' = FALSE
    /\ jIntent' = IF Mode = "post341" THEN FALSE ELSE jIntent
    /\ mIntent' = IF Mode = "post341" THEN FALSE ELSE mIntent
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jPausedByRun, runPaused, readRev, restarts>>

RestoreReadbackJournalFail ==
    /\ AllowDisturb
    /\ pc = "r_readback"
    /\ cfgVal = "baseline"
    /\ IF AtomicJournal
       THEN UNCHANGED <<jApplied, jIntent, mApplied, mIntent>>
       ELSE /\ mApplied' = FALSE
            /\ mIntent' = IF Mode = "post341" THEN FALSE ELSE mIntent
            /\ UNCHANGED <<jApplied, jIntent>>
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jPausedByRun, runPaused, readRev, restarts>>

RestoreReadbackMismatch ==
    /\ pc = "r_readback"
    /\ cfgVal # "baseline"
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestoreReadbackFail ==
    /\ pc = "r_readback"
    /\ pc' = "r_resume"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestoreKeepPaused ==
    /\ pc = "r_resume"
    /\ jPausedByRun
    /\ SettingsUnprovenMem
    /\ pc' = "stopped"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestoreResumeOk ==
    /\ pc = "r_resume"
    /\ jPausedByRun
    /\ ~SettingsUnprovenMem
    /\ paused' = FALSE
    /\ jPausedByRun' = FALSE
    /\ pc' = "done"
    /\ UNCHANGED <<cfgVal, rev, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, runPaused, readRev, restarts>>

RestoreResumeReplyLost ==
    /\ AllowDisturb
    /\ pc = "r_resume"
    /\ jPausedByRun
    /\ ~SettingsUnprovenMem
    /\ paused' = FALSE
    /\ pc' = "stopped"
    /\ UNCHANGED <<cfgVal, rev, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestoreResumeFail ==
    /\ AllowDisturb
    /\ pc = "r_resume"
    /\ jPausedByRun
    /\ ~SettingsUnprovenMem
    /\ pc' = "stopped"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

RestoreOperatorPausedSkip ==
    /\ pc = "r_resume"
    /\ ~jPausedByRun
    /\ pc' = IF SettingsUnprovenMem THEN "stopped" ELSE "done"
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, readRev, restarts>>

ToggleSettingsLock ==
    /\ AllowDisturb
    /\ pc \in {"cfg_sent", "r_enter", "r_get", "r_put", "stopped"}
    /\ locked' = ~locked
    /\ UNCHANGED <<cfgVal, rev, paused, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, pc, readRev, restarts>>

ConcurrentOwnedDrift ==
    /\ AllowDisturb
    /\ paused
    /\ pc \in {"r_put", "r_readback", "stopped"}
    /\ rev + 1 <= MaxRev
    /\ cfgVal # "drifted"
    /\ cfgVal' = "drifted"
    /\ rev' = rev + 1
    /\ UNCHANGED <<paused, locked, cfgPut, resPut, jIntent, jApplied, mIntent, mApplied, jPausedByRun, runPaused, pc, readRev, restarts>>

RecoverRestart ==
    /\ restarts < MaxRestarts
    /\ pc \in {"cfg_sent", "running", "r_enter", "r_confirm", "r_get", "r_put", "r_readback", "r_resume", "stopped"}
    /\ pc' = "r_enter"
    /\ restarts' = restarts + 1
    /\ readRev' = 1
    /\ mIntent' = jIntent
    /\ mApplied' = jApplied
    /\ UNCHANGED <<cfgVal, rev, paused, locked, cfgPut, resPut, jIntent, jApplied, jPausedByRun, runPaused>>

Done ==
    /\ pc \in {"done", "stopped"}
    /\ UNCHANGED vars

BoundStutter ==
    /\ (pc = "cfg_sent" /\ cfgPut.stage # "none" /\ cfgPut.rev = rev /\ NextRev("fixture") > MaxRev)
       \/ (pc = "r_put" /\ readRev = rev /\ NextRev("baseline") > MaxRev)
    /\ UNCHANGED vars

Next ==
    \/ ConfigureSend
    \/ CfgPutPassRevCheck
    \/ ConfigureCommitOk
    \/ ConfigureCommitReplyLost
    \/ ConfigureReject4xx
    \/ ConfigureTimeoutDelayed
    \/ ConfigureDrop
    \/ RunEnterRestore
    \/ LateCfgPutCommit
    \/ LateCfgPutReject
    \/ RestoreStartPre341Confirm
    \/ RestoreStartWrite
    \/ RestoreStartSkip
    \/ Pre341ConfirmOk
    \/ Pre341ConfirmFail
    \/ RestoreGetOk
    \/ RestoreGetFail
    \/ RestorePutCommitOk
    \/ RestorePutCommitReplyLost
    \/ RestorePutReject
    \/ RestorePutDelayOrDrop
    \/ LateResPutResolve
    \/ RestoreReadbackMatch
    \/ RestoreReadbackJournalFail
    \/ RestoreReadbackMismatch
    \/ RestoreReadbackFail
    \/ RestoreKeepPaused
    \/ RestoreResumeOk
    \/ RestoreResumeReplyLost
    \/ RestoreResumeFail
    \/ RestoreOperatorPausedSkip
    \/ ToggleSettingsLock
    \/ ConcurrentOwnedDrift
    \/ RecoverRestart
    \/ Done
    \/ BoundStutter

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ cfgVal \in {"baseline", "fixture", "drifted"}
    /\ rev \in 1..MaxRev
    /\ paused \in BOOLEAN
    /\ locked \in BOOLEAN
    /\ cfgPut \in PutStates
    /\ resPut \in PutStates
    /\ jIntent \in BOOLEAN
    /\ jApplied \in BOOLEAN
    /\ mIntent \in BOOLEAN
    /\ mApplied \in BOOLEAN
    /\ jPausedByRun \in BOOLEAN
    /\ runPaused \in BOOLEAN
    /\ pc \in PCs
    /\ readRev \in 1..MaxRev
    /\ restarts \in 0..MaxRestarts

NoDispatchWithFixture ==
    ~(~paused /\ cfgVal = "fixture")

NoResumeWhileUnproven ==
    ~(~paused /\ runPaused /\ (jIntent \/ jApplied))

NoLateFixtureCanLandAfterResume ==
    ~(~paused /\ cfgPut.stage # "none" /\ cfgPut.rev = rev)

NoResumeOperatorPause ==
    ~(~runPaused /\ ~paused)

=============================================================================
