#!/bin/bash
# Checks every witness the model claims, config by config. Each line must say
# "reached". Runs one TLC at a time with WORKERS workers (default 2).
cd "$(dirname "$0")" || exit 1
w() { cfg=$1; shift; for x in "$@"; do printf '%-9s ' "$cfg"; ./wit.sh "$cfg" "$x"; done; }
w Tree W_Compensated W_TwoCompensated W_ChildSealed W_Unknown W_Failed W_Released W_Maintained \
    W_UndoWithdrawn W_ConflictSeen W_UndoWaits W_HeldOwned W_Unsettled W_BothConfirmed \
    W_UndoRetried W_UndoRetriedDone W_UndoRetryWithdrawn W_UndoFailed W_UndoUnknown W_UndoResent \
    W_FinishedDropped W_AcceptedOpen W_Retried
w Await W_ReissueConfirmed W_FailedReissued W_UnknownReissued W_BothWritten W_Unknown W_Failed \
    W_ChildSealed W_Compensated
w Reissue W_UnknownReissued W_BothWritten W_ConflictSeen W_Resolved
w Step W_StepSealed W_ParentSealed W_Maintained W_Released
w Operator W_Resolved W_UndoFailed
w Order W_TwoCompensated W_UndoWaits W_UndoUnknown W_UndoRetryWithdrawn W_Maintained
w Pend W_Unsettled W_ChildSealed W_Compensated
exit 0
