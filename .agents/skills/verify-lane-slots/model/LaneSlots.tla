---- MODULE LaneSlots ----
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Lanes, Limit, Lease, Requests

VARIABLES phase, queue, count, ttl, claimGranted, fifoViolation
vars == <<phase, queue, count, ttl, claimGranted, fifoViolation>>

RECURSIVE Pos(_, _)
Pos(s, x) ==
    IF Len(s) = 0 THEN 0
    ELSE IF Head(s) = x THEN 1
    ELSE 1 + Pos(Tail(s), x)

RECURSIVE SumOccupied(_, _, _, _, _, _)
SumOccupied(s, idx, targetPos, cnt, t, g) ==
    IF idx > Len(s) THEN 0
    ELSE LET x == s[idx]
             add == IF idx # targetPos
                       /\ (idx < targetPos \/ g[x])
                       /\ t[x] > 0
                       /\ cnt[x] <= Limit
                    THEN cnt[x]
                    ELSE 0
         IN add + SumOccupied(s, idx + 1, targetPos, cnt, t, g)

RECURSIVE SumEarlierLiveWaiters(_, _, _)
SumEarlierLiveWaiters(s, idx, targetPos) ==
    IF idx >= targetPos \/ idx > Len(s) THEN 0
    ELSE LET w == s[idx]
             add == IF phase[w] = "waiting"
                       /\ ttl[w] > 0
                       /\ count[w] <= Limit
                    THEN count[w]
                    ELSE 0
         IN add + SumEarlierLiveWaiters(s, idx + 1, targetPos)

Retained(q) == SelectSeq(q, LAMBDA x: phase[x] # "done")

ActiveHeld ==
    LET holders == {l \in Lanes: phase[l] = "holding"}
        RECURSIVE SumSet(_)
        SumSet(S) ==
            IF S = {} THEN 0
            ELSE LET x == CHOOSE y \in S: TRUE
                 IN count[x] + SumSet(S \ {x})
    IN SumSet(holders)

Init ==
    /\ phase = [l \in Lanes |-> "idle"]
    /\ queue = <<>>
    /\ count = [l \in Lanes |-> 0]
    /\ ttl = [l \in Lanes |-> 0]
    /\ claimGranted = [l \in Lanes |-> FALSE]
    /\ fifoViolation = FALSE

SubmitClaim(l) ==
    /\ phase[l] = "idle"
    /\ \E c \in Requests:
        /\ phase' = [phase EXCEPT ![l] = "waiting"]
        /\ count' = [count EXCEPT ![l] = c]
        /\ queue' = Append(queue, l)
        /\ claimGranted' = [claimGranted EXCEPT ![l] = FALSE]
        /\ UNCHANGED <<ttl, fifoViolation>>

Renew(l) ==
    /\ phase[l] \in {"idle", "waiting", "holding"}
    /\ ttl[l] < Lease
    /\ ttl' = [ttl EXCEPT ![l] = Lease]
    /\ UNCHANGED <<phase, queue, count, claimGranted, fifoViolation>>

PollGrant(l) ==
    /\ phase[l] = "waiting"
    /\ ttl[l] > 0
    /\ LET r == Retained(queue)
           p == Pos(r, l)
           occ == SumOccupied(r, 1, p, count, ttl, claimGranted)
           ok == p > 0 /\ (claimGranted[l] \/ (count[l] <= Limit /\ occ + count[l] <= Limit))
           pairwiseBypass == \E i \in 1..(p - 1):
               LET w == r[i]
               IN phase[w] = "waiting"
                  /\ ttl[w] > 0
                  /\ count[w] <= Limit
                  /\ ActiveHeld + count[w] + count[l] > Limit
           earlierWaiters == SumEarlierLiveWaiters(r, 1, p)
           cumulativeBypass ==
               earlierWaiters > 0 /\ ActiveHeld + earlierWaiters + count[l] > Limit
           bypassed == ok /\ (pairwiseBypass \/ cumulativeBypass)
       IN /\ (ok \/ r # queue)
          /\ queue' = r
          /\ phase' = IF ok THEN [phase EXCEPT ![l] = "holding"] ELSE phase
          /\ claimGranted' = IF ok THEN [claimGranted EXCEPT ![l] = TRUE] ELSE claimGranted
          /\ fifoViolation' = (fifoViolation \/ bypassed)
          /\ UNCHANGED <<count, ttl>>

PartialRelease(l) ==
    /\ phase[l] = "holding"
    /\ count[l] > 0
    /\ count' = [count EXCEPT ![l] = count[l] - 1]
    /\ UNCHANGED <<phase, queue, ttl, claimGranted, fifoViolation>>

FinishHolding(l) ==
    /\ phase[l] = "holding"
    /\ phase' = [phase EXCEPT ![l] = "done"]
    /\ count' = [count EXCEPT ![l] = 0]
    /\ UNCHANGED <<queue, ttl, claimGranted, fifoViolation>>

CancelWaiting(l) ==
    /\ phase[l] = "waiting"
    /\ phase' = [phase EXCEPT ![l] = "done"]
    /\ count' = [count EXCEPT ![l] = 0]
    /\ UNCHANGED <<queue, ttl, claimGranted, fifoViolation>>

Abandon(l) ==
    /\ phase[l] \in {"waiting", "holding"}
    /\ phase' = [phase EXCEPT ![l] = "abandoned"]
    /\ UNCHANGED <<queue, count, ttl, claimGranted, fifoViolation>>

Tick ==
    /\ \A l \in Lanes: phase[l] = "holding" => ttl[l] > 1
    /\ \E l \in Lanes: ttl[l] > 0
    /\ ttl' = [l \in Lanes |-> IF ttl[l] > 0 THEN ttl[l] - 1 ELSE 0]
    /\ UNCHANGED <<phase, queue, count, claimGranted, fifoViolation>>

Done ==
    /\ \A l \in Lanes: phase[l] \in {"abandoned", "done"}
    /\ UNCHANGED vars

Next ==
    \/ \E l \in Lanes: SubmitClaim(l)
    \/ \E l \in Lanes: Renew(l)
    \/ \E l \in Lanes: PollGrant(l)
    \/ \E l \in Lanes: PartialRelease(l)
    \/ \E l \in Lanes: FinishHolding(l)
    \/ \E l \in Lanes: CancelWaiting(l)
    \/ \E l \in Lanes: Abandon(l)
    \/ Tick
    \/ Done

Fairness ==
    /\ \A l \in Lanes: WF_vars(Renew(l))
    /\ \A l \in Lanes: SF_vars(PollGrant(l))
    /\ \A l \in Lanes: WF_vars(FinishHolding(l))
    /\ WF_vars(Tick)

Spec == Init /\ [][Next]_vars /\ Fairness

ActiveSlotBound == ActiveHeld <= Limit
FifoAdmission == ~fifoViolation
LiveHoldersValid == \A l \in Lanes: phase[l] = "holding" => ttl[l] > 0 /\ claimGranted[l]

SurvivingLanesProgress ==
    \A l \in Lanes: [](phase[l] = "waiting" => <>(phase[l] # "waiting"))
====
