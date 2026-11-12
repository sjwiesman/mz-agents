#!/bin/bash
# Runs every witness of MODEL.md section 10. Each line must say "reached".
cd "$(dirname "$0")" || exit 1
export WORKERS=2 HEAP=6g
w() { cfg=$1; shift; ./wit.sh "$cfg" "$@" | sed "s/^/$cfg /"; }
w Tree W_Compensated W_TwoCompensated W_ChildSealed W_Unknown W_Failed W_Released W_Maintained W_UndoWithdrawn W_ConflictSeen W_UndoWaits W_HeldOwned W_Unsettled W_UndoRetried W_UndoRetriedDone W_UndoRetryWithdrawn W_UndoFailed W_UndoUnknown W_UndoResent W_FinishedDropped W_AcceptedOpen W_Reaccepted
w Await W_FailedReissued W_ReissueConfirmed W_UnknownReissued W_BothWritten W_StandsUndecided W_Unknown W_Failed W_ChildSealed W_Compensated
w Reissue W_FailedReissued W_UnknownReissued W_ConflictSeen W_Resolved
w Step W_StepSealed W_ParentSealed W_Reaccepted
w Operator W_Resolved W_UndoFailed
w Order W_TwoCompensated W_UndoWaits W_UndoUnknown W_UndoRetryWithdrawn W_AcceptedOpen W_Reaccepted
w Pend W_Unsettled W_ChildSealed W_Compensated W_StandsUndecided
