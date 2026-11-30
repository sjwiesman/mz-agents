#!/bin/bash
# Writes the .cfg files. One call of `cfg` per config:
#   cfg NAME SPEC "CONSTANT = value ..." [properties]
# Constants not given take the defaults below. With no properties given a
# Spec config checks every safety property, and a LiveSpec config every safety
# and every liveness property.
cd "$(dirname "$0")" || exit 1

SAFETY="TypeOK CaseSealOwns SealedEffectsKept SealedRunIsLive NoLateOwner StepSealRespected
SealedWasValid AcceptedWasValid WithdrawalDecided ChildDropDecided NoHeldAdmission NoUndoWhileUndecided
AppliedIsRecorded NonIdemAppliedOnce IdemAppliedOnce KeyExclusive RetryKeepsKey OneWritePerKey
OutcomeTruth UnknownIsHonest IdemFinalWasSent NoStaleRetry NoStaleResume NoContestedCommit
UnknownReissueIsChosen RetryableIsRetried FailedKeepsKey UndoNewestFirst UndoOnlyConfirmed LevelsNest
NoUnaskedUndo UnknownIsCounted SagaLeavesNothing IssueAfterUndo TakenBackOnce CommittedKept ChildOfEndedKept NoHeldCommit ReplacedNotUndone
WaitRecheckedBeforeDeadline WaitWithdrawalHolds OutcomeKept OnceObligation"
ACTION="SealFinal BaseAdvances FinalIsStable GivenUpIsDead MaintenanceInvisible"
LIVE="Converges Reactive DoneIsDecided Settles EntitledIsAdmitted OrphanIsUndone SagaEnds UndoWaitEnds UndoneIsReissued ObligationIsAnswered"
# Liveness checked only by the configs that name it.
DECIDE="DecisionFollowed"
# Witnesses that are action properties.
WITACT="W_SentBeforeDeadline"
# Action properties checked only by the configs that name them.
NAMED="PeekHoldsOnContinue"

cfg() {
    name=$1; spec=$2; over=$3; props=$4
    {
        echo "SPECIFICATION $spec"
        echo "CONSTANTS"
        for d in 'Effects = {"f", "e"}' 'PE0 = {}' 'PE1 = {}' 'KidOn = {}' 'CE0 = {}' 'CE1 = {}' 'AwaitP = "none"' \
                 'AwaitC = "none"' 'UseReissue = FALSE' 'ReissueUndone = FALSE' 'RaiseUnknown = {}' 'NoEnd = {}' 'UseStep = FALSE' \
                 'CommitP = {}' 'CommitC = {}' 'Timed = {}' 'Leavers = {}' 'UpdKeys = {}' \
                 'NonIdem = {"f"}' 'HasUndo = {"f", "e", "e2"}' 'FlipKeys = {}' \
                 'StaleDispatch = FALSE' 'MaxFlips = 2' 'MaxRuns = 3' 'MaxCrashes = 1' \
                 'MaxAttempts = 2' 'MaxLost = 1' 'MaxUndoFails = 0' 'MaxResolves = 0' 'MaxPermits = 0' \
                 'Choices = {"reissue", "done", "abandon"}' 'Saga = {}' 'UndoVals = {}' \
                 'UseTimer = FALSE' 'MaxNow = 0' 'Sleepers = {"P"}' 'SleepOn = {"0", "1"}' \
                 'Dl0 = 1' 'Dl1 = 1' 'DlC = 1' 'PreP0 = {}' 'PreP1 = {}' 'RaceP = FALSE' \
                 'FiredForm = FALSE' 'FiredP = FALSE' 'Dl2 = 1' 'PeekP = FALSE' 'Obl = {}' \
                 'Off = {}'; do
            key=${d%% =*}
            val=$(printf '%s\n' "$over" | sed -n "s/^ *$key = //p" | tail -1)
            if [ -n "$val" ]; then echo "    $key = $val"; else echo "    $d"; fi
        done
        if [ -n "$props" ]; then
            inv=""; act=""
            for p in $props; do
                case " $ACTION $LIVE $DECIDE $WITACT $NAMED " in *" $p "*) act="$act $p";; *) inv="$inv $p";; esac
            done
            [ -n "$inv" ] && { echo "INVARIANTS"; for p in $inv; do echo "    $p"; done; }
            [ -n "$act" ] && { echo "PROPERTIES"; for p in $act; do echo "    $p"; done; }
        else
            echo "INVARIANTS"; for p in $SAFETY; do echo "    $p"; done
            echo "PROPERTIES"; for p in $ACTION; do echo "    $p"; done
            [ "$spec" = LiveSpec ] && for p in $LIVE; do echo "    $p"; done
        fi
    } > "$name.cfg"
}

# The scenarios. Each line of a scenario is one constant.
TREE='PE0 = {"f"}
KidOn = {"1"}
CE0 = {"e"}
NoEnd = {"P"}
FlipKeys = {"x", "z"}'

AWAIT='Effects = {"e", "r"}
KidOn = {"0"}
CE0 = {"e"}
AwaitC = "e"
UseReissue = TRUE
NoEnd = {"P"}
NonIdem = {"e"}
FlipKeys = {"x", "z"}
MaxPermits = 1'

# The child declares "e", awaits it and reissues it. The parent declares "f",
# another version of the key, once x is 1.
REISSUE='Effects = {"f", "e", "r"}
PE1 = {"f"}
KidOn = {"0", "1"}
CE0 = {"e"}
AwaitC = "e"
UseReissue = TRUE
NoEnd = {"P"}
NonIdem = {"e"}
FlipKeys = {"x"}
MaxFlips = 1
MaxResolves = 1
MaxPermits = 1'

ORDER='Effects = {"e", "e2"}
KidOn = {"0"}
CE0 = {"e", "e2"}
NoEnd = {"P", "C"}
NonIdem = {"e2", "ue2"}
FlipKeys = {"x", "z"}'

STEP='Effects = {"f"}
PE0 = {"f"}
UseStep = TRUE
FlipKeys = {"x", "y"}'

PEND='Effects = {"f", "e2"}
PE1 = {"f"}
KidOn = {"1"}
CE0 = {"e2"}
AwaitP = "f"
RaiseUnknown = {"P"}
NoEnd = {"P"}
FlipKeys = {"x", "z"}'

FULL='Effects = {"f", "e", "e2", "r"}
PE0 = {"f"}
KidOn = {"1"}
CE0 = {"e", "e2"}
AwaitC = "e"
UseReissue = TRUE
NoEnd = {"P"}
UseStep = TRUE
FlipKeys = {"x", "y", "z"}
MaxUndoFails = 1
MaxResolves = 1'

# The child is a saga. With z at 0 it declares "e2" and "e" and awaits "e".
# When "e" fails it calls `ctx.undo()`. With z at 1 its whole body is
# `ctx.undo()`. The parent declares "e2" as well once x is 1.
SAGA='Effects = {"e", "e2"}
PE1 = {"e2"}
KidOn = {"0", "1"}
CE0 = {"e", "e2"}
AwaitC = "e"
Saga = {"C"}
UndoVals = {"1"}
NoEnd = {"P"}
NonIdem = {"e"}
FlipKeys = {"x", "z"}'

# The saga under a parent that stays pending. The parent awaits "f", on the
# key of "e". An operator resolves the conflict for "e", so "f" is never admitted.
SAGAPEND='Effects = {"f", "e", "e2"}
PE0 = {"f"}
KidOn = {"0"}
CE0 = {"e", "e2"}
AwaitP = "f"
AwaitC = "e"
Saga = {"C"}
NoEnd = {"P"}
NonIdem = {"e"}
HasUndo = {"e2"}
MaxCrashes = 0
MaxLost = 0
MaxResolves = 1'

# The parent is the saga. It declares "e2", and with x at 1 its whole body is
# `ctx.undo()`. The child declares "e2" as well while z is 0.
SAGAROOT='Effects = {"e2"}
PE0 = {"e2"}
KidOn = {"0", "1"}
CE0 = {"e2"}
Saga = {"P"}
UndoVals = {"1"}
NoEnd = {"P", "C"}
NonIdem = {}
FlipKeys = {"x", "z"}'

# The saga declares "e" and "e2" and awaits "e2". When "e2" fails it calls
# `ctx.undo()`, which undoes a confirmed "e" and waits for an operator's
# decision on an `unknown` "e". "r" is the next issue of "e".
SAGADECIDE='Effects = {"e", "e2", "r"}
KidOn = {"0", "1"}
CE0 = {"e", "e2"}
AwaitC = "e2"
Saga = {"C"}
UndoVals = {"1"}
NoEnd = {"P"}
NonIdem = {"e"}
FlipKeys = {"z"}
MaxFlips = 1
MaxPermits = 1'

# Recall, lift, recall again. The root declares "e" while x is 0 and stays
# open. "r" is the next issue of "e".
RECALL='Effects = {"e", "r"}
PE0 = {"e"}
NoEnd = {"P"}
NonIdem = {}
HasUndo = {"e", "r"}
FlipKeys = {"x"}'

# Every property, safety and liveness, per scenario.
cfg Tree LiveSpec "$TREE
MaxUndoFails = 1"
cfg Await LiveSpec "$AWAIT"
# A body that declares "e" and does not await it, and stays live: the declaration follows the decision.
cfg DecideUnawaited LiveSpec "$AWAIT
AwaitC = \"none\"
UseReissue = FALSE
NoEnd = {\"P\", \"C\"}" "$SAFETY $ACTION $LIVE $DECIDE"
# A failed commit reissued, and an unknown commit reissued on the decision.
cfg CommitReissue LiveSpec "$AWAIT
CommitC = {\"e\", \"r\"}
Obl = {\"e\", \"r\"}" "$SAFETY $ACTION $LIVE $DECIDE"
cfg Order LiveSpec "$ORDER
MaxLost = 0
MaxUndoFails = 1"
cfg Step LiveSpec "$STEP
MaxFlips = 3"
cfg Pend LiveSpec "$PEND"
# An operator resolves a conflict, and an undo may be refused until it fails.
cfg Operator LiveSpec "$TREE
MaxCrashes = 0
MaxUndoFails = 2
MaxResolves = 1"
# An operator chooses the reissue of an unknown effect while another version
# of its key is declared, and may resolve the conflict.
cfg Reissue LiveSpec "$REISSUE
MaxUndoFails = 1"
# A saga that awaits `ctx.undo()`.
cfg Saga LiveSpec "$SAGA
MaxCrashes = 0
MaxLost = 0
MaxUndoFails = 1"
cfg SagaPend LiveSpec "$SAGAPEND"
cfg SagaRoot LiveSpec "$SAGAROOT
MaxFlips = 3
MaxCrashes = 0
MaxLost = 0
MaxUndoFails = 1"

cfg SagaDecide LiveSpec "$SAGADECIDE"
# The saga with a crash, a lost response and an `unknown` answer, with one
# input change and four runs: small enough for the liveness properties.
cfg SagaLive LiveSpec "$SAGA
MaxFlips = 1
MaxRuns = 4
MaxUndoFails = 1"
# The next issue of a compensated effect, declared and not awaited.
cfg Recall LiveSpec "$RECALL
MaxFlips = 3
MaxRuns = 4"
# The same with a body that awaits the effect and reissues it when it fails.
cfg RecallAwait LiveSpec "$RECALL
AwaitP = \"e\"
UseReissue = TRUE
NonIdem = {\"e\"}
MaxRuns = 4
MaxPermits = 1"


# A stop: either case may depart or be stopped.
STOP="$TREE
Leavers = {\"P\", \"C\"}"

# The root maintains "e2", and commits "f" once x is 1, and stays live. The
# child, declared while x is 0, maintains "f" while z is 0: the root's commit
# of "f" commits the effect the child maintained. The root may be stopped.
COMMIT='Effects = {"f", "e2"}
PE0 = {"e2"}
PE1 = {"f", "e2"}
CommitP = {"f"}
KidOn = {"0"}
CE0 = {"f"}
NoEnd = {"P", "C"}
NonIdem = {}
FlipKeys = {"x", "z"}
Leavers = {"P"}'

# Recall, lift, recall again, with a commit time on "e".
TIMED="$RECALL
Timed = {\"e\"}"

# The child commits "e" and ends. The root, live, commits "f" on the same key
# once x is 1: the ended child's effect frees the key.
ENDKEY='Effects = {"f", "e"}
PE1 = {"f"}
KidOn = {"0", "1"}
CE0 = {"e"}
CommitP = {"f"}
CommitC = {"e"}
NoEnd = {"P"}
HasUndo = {}
NonIdem = {}
FlipKeys = {"x"}
MaxFlips = 1'

# The root maintains "e" while x is 0 and "f", on the same key, while x is
# 1. The action of the key declares `update=`. "r" is the next issue of "e",
# which an update compensated.
UPDATE='Effects = {"f", "e", "r"}
PE0 = {"e"}
PE1 = {"f"}
NoEnd = {"P"}
NonIdem = {}
FlipKeys = {"x"}
UpdKeys = {"k"}'

# The child commits "e" and stays live. The root declares the child while x
# is 0 and maintains "f", on the same key, while x is 1: the child stops
# existing, its commit ends, and the child exists again once x is back at 0.
RESPAWN='Effects = {"f", "e"}
PE1 = {"f"}
KidOn = {"0"}
CE0 = {"e"}
CommitC = {"e"}
NoEnd = {"P", "C"}
HasUndo = {"f"}
NonIdem = {}
FlipKeys = {"x"}'

# Two cases and one `update=` key. The child maintains "e" while z is 0, and
# the root maintains "f", another version of the key, while x is 1.
UPDCHILD='Effects = {"f", "e"}
PE1 = {"f"}
KidOn = {"0", "1"}
CE0 = {"e"}
NoEnd = {"P", "C"}
NonIdem = {}
FlipKeys = {"x", "z"}
UpdKeys = {"k"}'

# The root declares "f" and the child, and ends. The child maintains "e2"
# while z is 0, stays live and may be stopped.
PARENT='Effects = {"f", "e2"}
PE0 = {"f"}
KidOn = {"0"}
CE0 = {"e2"}
NoEnd = {"C"}
NonIdem = {}
FlipKeys = {"z"}
Leavers = {"C"}'

cfg Stop LiveSpec "$STOP
MaxCrashes = 0
MaxLost = 0"
cfg Commit LiveSpec "$COMMIT
MaxFlips = 3
MaxCrashes = 0
MaxLost = 0"
cfg Timed LiveSpec "$TIMED
MaxFlips = 3
MaxRuns = 4"
cfg EndKey LiveSpec "$ENDKEY"
cfg Update LiveSpec "$UPDATE
MaxFlips = 3
MaxRuns = 4"
# The update with a commit time on the effect it replaces. The committed
# effect ends once the root drops it, another version takes the key, and the
# root declares the committed effect again.
cfg UpdateTimed LiveSpec "$UPDATE
Timed = {\"e\"}
MaxFlips = 3
MaxRuns = 4"
cfg Respawn LiveSpec "$RESPAWN"
cfg UpdateChild LiveSpec "$UPDCHILD
MaxFlips = 3
MaxCrashes = 0
MaxLost = 0"
cfg Parent LiveSpec "$PARENT
MaxFlips = 2"

# Safety only.
# The saga with a crash, a lost response and an `unknown` answer.
cfg SagaCrash Spec "$SAGA
MaxUndoFails = 1"
# More input changes, runs and crashes.
cfg Deep Spec "$TREE
MaxFlips = 3
MaxRuns = 4
MaxCrashes = 2"
# The two-case update with a crash, a lost response and an `unknown` answer.
cfg UpdateCrash Spec "$UPDCHILD
MaxFlips = 3"
# An invocation may start for a case that is not due.
cfg Stale Spec "$TREE
StaleDispatch = TRUE
MaxCrashes = 0
MaxLost = 0"
# Every feature at once. The environment only changes inputs.
cfg Full Spec "$FULL
MaxCrashes = 0
MaxLost = 0
MaxUndoFails = 0
MaxResolves = 0
MaxAttempts = 1"

# One case, no child: the scenarios of the Sealer model.
SEAL='PE0 = {"f"}
FlipKeys = {"x"}
MaxFlips = 3'
STEP1='UseStep = TRUE
FlipKeys = {"y"}
MaxFlips = 3'

# Mutations: one rule off, and the property that must fail.
cfg Mut_A1 Spec "$SEAL
Off = {\"A1\"}" "CaseSealOwns SealedEffectsKept"
cfg Mut_A2 Spec "$TREE
Off = {\"A2\"}" "WithdrawalDecided ChildDropDecided"
# Acceptance read from a view over `rollback` instead of a stored row.
cfg Mut_A2V Spec "$ORDER
Off = {\"A2V\"}" "WithdrawalDecided ChildDropDecided"
cfg Mut_A4 Spec "$TREE
Off = {\"A4\"}" "SealedEffectsKept SealedRunIsLive"
cfg Mut_B1 Spec "$STEP1
Off = {\"B1\"}" "StepSealRespected"
cfg Mut_B2 Spec "$STEP1
Off = {\"B2\"}" "StepSealRespected"
cfg Mut_C1 Spec "$TREE
Off = {\"C1\"}" "NoUndoWhileUndecided"
cfg Mut_C2 Spec "$ORDER
Off = {\"C2\"}" "UndoNewestFirst"
cfg Mut_C3 Spec "$ORDER
Off = {\"C3\"}" "NoUndoWhileUndecided"
# The parents of a declarer read from the kept runs instead of the stored table.
cfg Mut_C3V Spec "$ORDER
Off = {\"C3V\"}" "NoUndoWhileUndecided"
# A row of `declared` is deleted with the run that wrote it.
cfg Mut_C2m Spec "$ORDER
Off = {\"C2\", \"C3V\"}" "MaintenanceInvisible"
cfg Mut_D1 Spec "$TREE
Off = {\"D1\"}" "NoContestedCommit"
cfg Mut_D2 Spec "$TREE
Off = {\"D2\"}" "NoContestedCommit"
# The levels of certainty.
cfg Mut_H Spec "$TREE
Off = {\"H\"}" "NoHeldAdmission"
cfg Mut_K4 Spec "$TREE
Off = {\"K4\"}" "NoHeldAdmission"
cfg Mut_L1 LiveSpec "$AWAIT
MaxFlips = 0
MaxCrashes = 0
MaxLost = 0
Off = {\"L1\"}" "EntitledIsAdmitted"
cfg Mut_L2 Spec "$PEND
Off = {\"L2\"}" "NoUndoWhileUndecided"
cfg Mut_L3 Spec "$TREE
Off = {\"L3\"}" "NoUndoWhileUndecided"
# Maintenance deletes the run a step seal names.
cfg Mut_M2 Spec "$STEP
Off = {\"M2\"}" "SealFinal"
# The gate's own rules.
cfg Mut_K Spec "$TREE
Off = {\"K\"}" "KeyExclusive OneWritePerKey"
cfg Mut_FK Spec "$TREE
Off = {\"FK\"}" "FailedKeepsKey"
# A failed effect yields its key to a version with no resolution that names it.
cfg Mut_FR Spec "$TREE
MaxResolves = 1
Off = {\"FR\"}" "FailedKeepsKey"
# A resolution opens the key of an unknown effect.
cfg Mut_FRU Spec "$REISSUE
Off = {\"FRU\"}" "UnknownReissueIsChosen"
cfg Mut_U Spec "$TREE
Off = {\"U\"}" "OutcomeTruth"
cfg Mut_W Spec "$TREE
Off = {\"W\"}" "NonIdemAppliedOnce IdemAppliedOnce"
cfg Mut_F1 LiveSpec "$AWAIT
NoEnd = {\"P\", \"C\"}
MaxFlips = 0
MaxCrashes = 0
MaxLost = 0
Off = {\"F1\"}" "EntitledIsAdmitted"
cfg Mut_F2 Spec "$TREE
Off = {\"F2\"}" "NoStaleRetry"
cfg Mut_F3 Spec "$TREE
MaxAttempts = 1
Off = {\"F3\"}" "IdemFinalWasSent"
cfg Mut_F6 Spec "$TREE
Off = {\"F6\"}" "UnknownIsHonest"
# The reissue of an unknown effect.
cfg Mut_F8 LiveSpec "$AWAIT
MaxFlips = 0
MaxLost = 0
Off = {\"F8\"}" "EntitledIsAdmitted"
cfg Mut_F9 Spec "$AWAIT
MaxFlips = 0
MaxCrashes = 0
MaxLost = 0
MaxResolves = 1
Off = {\"F9\"}" "GivenUpIsDead"
cfg Mut_F10 Spec "$REISSUE
MaxLost = 0
Off = {\"F10\"}" "UnknownReissueIsChosen"
# The undo as an effect.
cfg Mut_UR Spec "$TREE
MaxUndoFails = 1
Off = {\"UR\"}" "RetryableIsRetried"
cfg Mut_UF2 Spec "$TREE
MaxUndoFails = 1
Off = {\"UF2\"}" "NoStaleRetry"
cfg Mut_UF3 Spec "$TREE
MaxAttempts = 1
Off = {\"UF3\"}" "IdemFinalWasSent"
cfg Mut_UF6 Spec "$TREE
MaxUndoFails = 1
Off = {\"UF6\"}" "UnknownIsHonest"
# The undo a case asks for. E0 off is the rule without the asked arm: the
# saga never ends. E1 off is the asked arm with the wait of an orphan.
SAGA1='MaxFlips = 0
MaxCrashes = 0
MaxLost = 0'
cfg Mut_E0 LiveSpec "$SAGA
$SAGA1
Off = {\"E0\"}" "SagaEnds"
cfg Mut_E1 LiveSpec "$SAGA
$SAGA1
Off = {\"E1\"}" "SagaEnds"
cfg Mut_E2 LiveSpec "$SAGAPEND
Off = {\"E2\"}" "SagaEnds"
cfg Mut_E3 Spec "$SAGA
Off = {\"E3\"}" "NoUnaskedUndo"
cfg Mut_E4 Spec "$SAGA
Off = {\"E4\"}" "NoUnaskedUndo"
cfg Mut_E6 Spec "$SAGAROOT
MaxFlips = 3
Off = {\"E6\"}" "NoUndoWhileUndecided"
# The answer `unknown`.
cfg Mut_UK Spec "$TREE
Off = {\"UK\"}" "AppliedIsRecorded OutcomeTruth"
cfg Mut_UC Spec "$TREE
Off = {\"UC\"}" "UnknownIsCounted"
# The operator's decision.
cfg Mut_H9 Spec "$AWAIT
MaxFlips = 0
Off = {\"H9\"}" "UnknownReissueIsChosen"
cfg Mut_DL LiveSpec "$AWAIT
AwaitC = \"none\"
UseReissue = FALSE
NoEnd = {\"P\", \"C\"}
Off = {\"DL\"}" "$DECIDE"
# `ctx.undo()` and the effects in flight.
cfg Mut_E7 Spec "$SAGA
MaxCrashes = 0
MaxLost = 0
Off = {\"E7\"}" "SagaLeavesNothing"
cfg Mut_E8 Spec "$SAGADECIDE
Off = {\"E8\"}" "SagaLeavesNothing"
# The next issue of a compensated effect.
cfg Mut_R0 LiveSpec "$RECALL
MaxRuns = 4
MaxCrashes = 0
MaxLost = 0
Off = {\"AR\"}" "UndoneIsReissued"
cfg Mut_R1 Spec "$RECALL
Off = {\"R1\"}" "IssueAfterUndo"
cfg Mut_R2 Spec "$SAGADECIDE
Off = {\"R2\"}" "IssueAfterUndo"
cfg Mut_R3 Spec "$RECALL
Off = {\"R3\"}" "IssueAfterUndo"
# Maintain, commit and end.
cfg Mut_CM Spec "$COMMIT
Off = {\"CM\"}" "CommittedKept"
cfg Mut_CU Spec "$SAGA
CommitC = {\"e2\"}
MaxCrashes = 0
MaxLost = 0
Off = {\"CU\"}" "CommittedKept"
cfg Mut_CD Spec "$TIMED
MaxFlips = 3
Off = {\"CD\"}" "CommittedKept"
cfg Mut_CV Spec "$COMMIT
MaxFlips = 3
Off = {\"CV\"}" "CommittedKept"
cfg Mut_CA Spec "$COMMIT
MaxFlips = 3
Off = {\"CA\"}" "CommittedKept"
cfg Mut_KP Spec "$PARENT
Off = {\"KP\"}" "ChildOfEndedKept"
cfg Mut_KL LiveSpec "$PARENT
MaxCrashes = 0
MaxLost = 0
Off = {\"KL\"}" "OrphanIsUndone"
cfg Mut_EK LiveSpec "$ENDKEY
MaxCrashes = 0
MaxLost = 0
Off = {\"EK\"}" "EntitledIsAdmitted"
cfg Mut_UP Spec "$UPDATE
MaxFlips = 3
Off = {\"UP\"}" "ReplacedNotUndone"
cfg Mut_UU Spec "$UPDCHILD
MaxCrashes = 0
MaxLost = 0
Off = {\"UU\"}" "TakenBackOnce"
cfg Mut_UA Spec "$UPDCHILD
MaxFlips = 3
MaxCrashes = 0
MaxLost = 0
Off = {\"UA\"}" "TakenBackOnce"
# An ended effect that its case declares again takes its key back.
cfg Mut_ES Spec "$UPDATE
Timed = {\"e\"}
MaxFlips = 3
MaxRuns = 4
Off = {\"ES\"}" "KeyExclusive OneWritePerKey"
# The same for a child that exists again.
cfg Mut_ESC Spec "$RESPAWN
Off = {\"ES\"}" "KeyExclusive OneWritePerKey"
cfg Mut_CS Spec "$COMMIT
MaxFlips = 3
Off = {\"CS\"}" "NoHeldCommit"
# A commit is an obligation with a scope (DD37). The effects in Obl are one
# obligation. A row that returns after its grace is a case that exists again
# or another case that commits another effect of the obligation.
# Respawn where P commits f once x is 1: the second stay commits other args.
RETURN="$RESPAWN
CommitP = {\"f\", \"e\"}
Obl = {\"f\", \"e\"}"
# C maintains e, and P commits it while x is 0, which converts it.
RETURNCONVERT="$RESPAWN
PE0 = {\"e\"}
CommitP = {\"f\", \"e\"}
CommitC = {}
HasUndo = {\"f\", \"e\"}
Obl = {\"f\", \"e\"}"
# Two live cases, scope "key": P commits f, C commits e.
SHAREKEY='Effects = {"f", "e"}
PE0 = {"f"}
PE1 = {"f"}
KidOn = {"0", "1"}
CE0 = {"e"}
CE1 = {"e"}
CommitP = {"f", "e"}
CommitC = {"f", "e"}
NoEnd = {"P", "C"}
HasUndo = {"f"}
NonIdem = {}
FlipKeys = {"x", "z"}
MaxFlips = 1
MaxResolves = 1
Obl = {"f", "e"}'
# C commits e, which may end unknown, and an operator may choose reissue.
# Then the row returns: P commits f of the same obligation.
DECIDERETURN="$RESPAWN
Effects = {\"f\", \"e\", \"r\"}
CommitP = {\"f\", \"e\", \"r\"}
CommitC = {\"e\", \"r\"}
NonIdem = {\"e\"}
HasUndo = {\"f\", \"e\", \"e2\"}
MaxCrashes = 0
MaxPermits = 1
Obl = {\"f\", \"e\", \"r\"}"
cfg Return LiveSpec "$RETURN"
cfg ReturnConvert LiveSpec "$RETURNCONVERT"
cfg ShareKey LiveSpec "$SHAREKEY"
cfg DecideReturn LiveSpec "$DECIDERETURN" "$SAFETY $ACTION $LIVE $DECIDE"
# Mutations of DD37. In Return the resolution alone stops a second
# admission, so Mut_OG turns off the gate condition and the resolution.
cfg Mut_OG Spec "$RETURN
Off = {\"OG\", \"OR\"}" "OnceObligation"
cfg Mut_OR LiveSpec "$RETURN
Off = {\"OR\"}" "ObligationIsAnswered"
cfg Mut_OU LiveSpec "$DECIDERETURN
Off = {\"OU\"}" "ObligationIsAnswered"

# A run that waits only for time is a decision (DD38). P's timer is read on
# the values in SleepOn, with the deadline Dl0 or Dl1 by x.

# The deadline does not move. With x at 0 P declares e2, waits, then
# declares e. With x at 1 it declares e and does not wait. e, declared by a
# done run, is withdrawn by a timed wait. No crash and no lost response, so
# that the liveness check stays small.
SLEEP='Effects = {"e", "e2"}
PE0 = {"e"}
PE1 = {"e"}
PreP0 = {"e2"}
SleepOn = {"0"}
UseTimer = TRUE
Dl0 = 2
Dl1 = 2
MaxNow = 2
NoEnd = {"P"}
NonIdem = {}
FlipKeys = {"x"}
MaxRuns = 4
MaxCrashes = 0
MaxLost = 0'

# Dunning: P waits, then maintains e, with an undo. r is the next issue of e.
# x moves the deadline from 1 to 2, after it fired.
SLEEPLATER='Effects = {"e", "r"}
PE0 = {"e"}
PE1 = {"e"}
UseTimer = TRUE
Dl0 = 1
Dl1 = 2
MaxNow = 2
NoEnd = {"P"}
NonIdem = {}
HasUndo = {"e", "r"}
FlipKeys = {"x"}
MaxFlips = 1
MaxRuns = 5'

# x moves the deadline from 3 to 2, and what P declares before the wait. No
# crash and no lost response, so that the liveness check stays small.
SLEEPEARLIER='Effects = {"e", "e2"}
PE0 = {"e"}
PE1 = {"e"}
PreP0 = {"e2"}
UseTimer = TRUE
Dl0 = 3
Dl1 = 2
MaxNow = 3
NoEnd = {"P"}
NonIdem = {}
FlipKeys = {"x"}
MaxFlips = 1
MaxRuns = 4
MaxCrashes = 0
MaxLost = 0'

# x moves the deadline from 1 to 0, behind the clock, which never moves.
SLEEPPAST='Effects = {"e", "e2"}
PE0 = {"e"}
PE1 = {"e"}
PreP0 = {"e2"}
UseTimer = TRUE
Dl0 = 1
Dl1 = 0
MaxNow = 0
NoEnd = {"P"}
NonIdem = {}
FlipKeys = {"x"}
MaxFlips = 1'

# With x at 0 P maintains e and does not wait. With x at 1 it waits until
# 1, then maintains e. The clock may pass the deadline at any step.
SLEEPFLIGHT='Effects = {"e"}
PE0 = {"e"}
PE1 = {"e"}
SleepOn = {"1"}
UseTimer = TRUE
Dl1 = 1
MaxNow = 1
NoEnd = {"P"}
NonIdem = {}
HasUndo = {"e"}
FlipKeys = {"x"}
MaxFlips = 1'

# P reads a second timer, deadline 1, with `fired` and skips the wait on the
# first, deadline 2, once it fired. With x at 1 P maintains e and does not wait.
SLEEPTWO='Effects = {"e", "r"}
PE0 = {"e"}
PE1 = {"e"}
SleepOn = {"0"}
UseTimer = TRUE
FiredP = TRUE
Dl0 = 2
Dl1 = 2
Dl2 = 1
MaxNow = 2
NoEnd = {"P"}
NonIdem = {}
HasUndo = {"e", "r"}
FlipKeys = {"x"}
MaxRuns = 4'

# With x at 1 P waits on its timer or on w. With x at 0 it maintains e and
# does not wait.
SLEEPMIXED='Effects = {"e"}
PE0 = {"e"}
PE1 = {"e"}
SleepOn = {"1"}
UseTimer = TRUE
RaceP = TRUE
Dl1 = 1
MaxNow = 1
NoEnd = {"P"}
NonIdem = {}
HasUndo = {"e"}
FlipKeys = {"x", "w"}
MaxRuns = 4'

# P waits, then declares C and ends. x moves its deadline from 1 to 3. C
# waits until 2, then maintains e2, and stays live. No crash and no lost
# response, so that the liveness check stays small.
SLEEPCHILD='Effects = {"e2"}
PE0 = {}
PE1 = {}
KidOn = {"0", "1"}
CE0 = {"e2"}
Sleepers = {"P", "C"}
UseTimer = TRUE
Dl0 = 1
Dl1 = 3
DlC = 2
MaxNow = 3
NoEnd = {"C"}
NonIdem = {}
FlipKeys = {"x"}
MaxFlips = 1
MaxRuns = 4
MaxCrashes = 0
MaxLost = 0'

cfg Sleep LiveSpec "$SLEEP"
cfg SleepLater LiveSpec "$SLEEPLATER"
cfg SleepEarlier LiveSpec "$SLEEPEARLIER"
cfg SleepPast LiveSpec "$SLEEPPAST"
# The test of the deadline against `read_at` off, with the recheck in place.
cfg SleepPastNoTP LiveSpec "$SLEEPPAST
Off = {\"TP\"}"
cfg SleepFlight LiveSpec "$SLEEPFLIGHT"
cfg SleepTwo LiveSpec "$SLEEPTWO"
cfg SleepMixed LiveSpec "$SLEEPMIXED"
cfg SleepChild LiveSpec "$SLEEPCHILD"
# The body that reads the timer with `fired` and returns.
cfg Fired LiveSpec "$SLEEP
FiredForm = TRUE"
cfg FiredLater LiveSpec "$SLEEPLATER
FiredForm = TRUE"

# A read that is no premise (DD39). P peeks q and declares by it.
cfg Peek LiveSpec "$TREE
PeekP = TRUE
FlipKeys = {\"x\", \"z\", \"q\"}
MaxUndoFails = 1"
# The peek inside step S.
cfg PeekStep LiveSpec "$STEP
PeekP = TRUE
FlipKeys = {\"x\", \"y\", \"q\"}
MaxFlips = 3"
# A peek holds while its run continues (DD41). P peeks q, declares f by it
# and awaits f, and q flips while it waits.
PEEKAWAIT="$TREE
PE1 = {}
AwaitP = \"f\"
PeekP = TRUE
FlipKeys = {\"x\", \"z\", \"q\"}"
cfg PeekAwait LiveSpec "$PEEKAWAIT" "$SAFETY $ACTION $LIVE PeekHoldsOnContinue"
# A continuation that peeks afresh: must be violated.
cfg Mut_PH Spec "$PEEKAWAIT
Off = {\"PH\"}" "PeekHoldsOnContinue"
# The peek inside S, and P awaits f after S: x may move while it waits, and
# the peek in S holds while y does not.
PEEKSTEPAWAIT="$STEP
AwaitP = \"f\"
PeekP = TRUE
FlipKeys = {\"x\", \"y\", \"q\"}"
cfg PeekStepAwait LiveSpec "$PEEKSTEPAWAIT" "$SAFETY $ACTION $LIVE PeekHoldsOnContinue"
# A peek in S held by the body's rule: a move of x refreshes it. Must be violated.
cfg Mut_PS Spec "$PEEKSTEPAWAIT
Off = {\"PS\"}" "PeekHoldsOnContinue"
# The guarantee a peek gives up, false of the model: must be violated.
cfg Peek_Lag Spec "$TREE
PeekP = TRUE
FlipKeys = {\"x\", \"z\", \"q\"}" "FollowsPeek"

# Mutations of DD38.
cfg Mut_TN Spec "$SLEEPMIXED
Off = {\"TN\"}" "WaitWithdrawalHolds WaitRecheckedBeforeDeadline"
cfg Mut_TO Spec "$SLEEPLATER
Off = {\"TO\"}" "OutcomeKept"
cfg Mut_TR Spec "$SLEEPFLIGHT
Off = {\"TR\"}" "AcceptedWasValid WaitRecheckedBeforeDeadline"
cfg Mut_TP Spec "$SLEEPPAST
Off = {\"TR\", \"TP\"}" "AcceptedWasValid WaitRecheckedBeforeDeadline"

# Witnesses of DD38: each property is false of the spec, and must be violated.
cfg Sleep_WitnessWithdrew Spec "$SLEEPLATER" "W_WaitWithdrew"
cfg Sleep_WitnessNextIssue Spec "$SLEEPLATER" "W_NextIssueSent"
cfg Sleep_WitnessCrossed Spec "$SLEEPFLIGHT" "W_WaitPastDeadline"
cfg Sleep_WitnessTwo Spec "$SLEEPTWO" "W_SentBeforeDeadline"
exit 0
