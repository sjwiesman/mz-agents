#!/bin/bash
# Writes the .cfg files. One call of `cfg` per config:
#   cfg NAME SPEC "CONSTANT = value ..." [properties]
# Constants not given take the defaults below. With no properties given a
# Spec config checks every safety property, and a LiveSpec config every safety
# and every liveness property.
cd "$(dirname "$0")" || exit 1

SAFETY="TypeOK CaseSealOwns SealedEffectsKept SealedRunIsLive NoLateOwner StepSealRespected
SealedWasValid AcceptedWasValid WithdrawalDecided ChildDropDecided NoHeldCommit NoUndoWhileUndecided
AppliedIsRecorded NonIdemAppliedOnce IdemAppliedOnce KeyExclusive RetryKeepsKey OneWritePerKey
OutcomeTruth UnknownIsHonest IdemFinalWasSent NoStaleRetry NoStaleResume NoContestedCommit
UnknownReissueIsChosen RetryableIsRetried FailedKeepsKey UndoNewestFirst UndoOnlyConfirmed LevelsNest"
ACTION="SealFinal BaseAdvances FinalIsStable GivenUpIsDead MaintenanceInvisible"
LIVE="Converges Reactive DoneIsDecided Settles EntitledIsAdmitted OrphanIsUndone"

cfg() {
    name=$1; spec=$2; over=$3; props=$4
    {
        echo "SPECIFICATION $spec"
        echo "CONSTANTS"
        for d in 'Effects = {"f", "e"}' 'PE0 = {}' 'PE1 = {}' 'KidOn = {}' 'CE0 = {}' 'CE1 = {}' 'AwaitP = "none"' \
                 'AwaitC = "none"' 'UseReissue = FALSE' 'KeepOpen = {}' 'UseStep = FALSE' \
                 'NonIdem = {"f"}' 'HasUndo = {"f", "e", "e2"}' 'FlipKeys = {}' \
                 'StaleDispatch = FALSE' 'MaxFlips = 2' 'MaxRuns = 3' 'MaxCrashes = 1' \
                 'MaxAttempts = 2' 'MaxLost = 1' 'MaxUndoFails = 0' 'MaxResolves = 0' 'MaxPermits = 0' \
                 'Off = {}'; do
            key=${d%% =*}
            val=$(printf '%s\n' "$over" | sed -n "s/^ *$key = //p" | tail -1)
            if [ -n "$val" ]; then echo "    $key = $val"; else echo "    $d"; fi
        done
        if [ -n "$props" ]; then
            inv=""; act=""
            for p in $props; do
                case " $ACTION $LIVE " in *" $p "*) act="$act $p";; *) inv="$inv $p";; esac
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
KeepOpen = {"P"}
FlipKeys = {"x", "z"}'

AWAIT='Effects = {"e", "r"}
KidOn = {"0"}
CE0 = {"e"}
AwaitC = "e"
UseReissue = TRUE
KeepOpen = {"P"}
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
KeepOpen = {"P"}
NonIdem = {"e"}
FlipKeys = {"x"}
MaxFlips = 1
MaxResolves = 1
MaxPermits = 1'

ORDER='Effects = {"e", "e2"}
KidOn = {"0"}
CE0 = {"e", "e2"}
KeepOpen = {"P", "C"}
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
KeepOpen = {"P"}
FlipKeys = {"x", "z"}'

FULL='Effects = {"f", "e", "e2", "r"}
PE0 = {"f"}
KidOn = {"1"}
CE0 = {"e", "e2"}
AwaitC = "e"
UseReissue = TRUE
KeepOpen = {"P"}
UseStep = TRUE
FlipKeys = {"x", "y", "z"}
MaxUndoFails = 1
MaxResolves = 1'

# Every property, safety and liveness, per scenario.
cfg Tree LiveSpec "$TREE
MaxUndoFails = 1"
cfg Await LiveSpec "$AWAIT"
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

# Safety only.
# More input changes, runs and crashes.
cfg Deep Spec "$TREE
MaxFlips = 3
MaxRuns = 4
MaxCrashes = 2"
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
# The levels of commitment.
cfg Mut_H Spec "$TREE
Off = {\"H\"}" "NoHeldCommit"
cfg Mut_K4 Spec "$TREE
Off = {\"K4\"}" "NoHeldCommit"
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
cfg Mut_U Spec "$TREE
Off = {\"U\"}" "OutcomeTruth"
cfg Mut_W Spec "$TREE
Off = {\"W\"}" "NonIdemAppliedOnce IdemAppliedOnce"
cfg Mut_F1 LiveSpec "$AWAIT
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
exit 0
