#!/bin/sh
# Writes the configs. One line per config:
#   name runtimes cases UseScope FlipKeys PendingVals FixLatest FixRollback FixFirstWins SealPerCase
#   AtomicSettle MaxFlips MaxRuns MaxCrashes
cd "$(dirname "$0")" || exit 1
mk() {
cat > "$1.cfg" <<END
SPECIFICATION Spec
CHECK_DEADLOCK FALSE
CONSTANTS
    Runtimes = $2
    Cases = $3
    UseScope = $4
    FlipKeys = $5
    PendingVals = $6
    FixLatest = $7
    FixRollback = $8
    FixFirstWins = $9
    SealPerCase = ${10}
    AtomicSettle = ${11}
    MaxFlips = ${12}
    MaxRuns = ${13}
    MaxCrashes = ${14}
INVARIANTS
    TypeOK
    CaseSealOwns
    SealedEffectsKept
    SealedRunIsLive
    NoLateOwner
    StepSealRespected
    SealedOnce
    SealRowsAgree
PROPERTIES
    SealOutputFinal
END
}
T=TRUE; F=FALSE
#  name           runtimes cases     scope keys        pending latest rollb first percase atomic flips runs crashes
mk Case_asis      '{A}'    '{c1}'    $F    '{"x"}'     '{}'    $F     $F    $F    $F      $F     3     3    1
mk Case_atomic    '{A}'    '{c1}'    $F    '{"x"}'     '{}'    $F     $F    $F    $F      $T     3     3    1
mk Case_fixed     '{A}'    '{c1}'    $F    '{"x"}'     '{}'    $T     $T    $T    $T      $F     3     3    1
mk Pending_asis   '{A}'    '{c1}'    $F    '{"x"}'     '{"1"}' $F     $F    $F    $F      $F     3     3    1
mk Pending_fixed  '{A}'    '{c1}'    $F    '{"x"}'     '{"1"}' $T     $T    $T    $T      $F     3     3    1
mk Step_asis      '{A}'    '{c1}'    $T    '{"y"}'     '{}'    $F     $F    $F    $F      $F     3     3    1
mk Step_atomic    '{A}'    '{c1}'    $T    '{"y"}'     '{}'    $F     $F    $F    $F      $T     3     3    1
mk Step_latest    '{A}'    '{c1}'    $T    '{"y"}'     '{}'    $T     $F    $F    $F      $F     3     3    1
mk Step_rollback  '{A}'    '{c1}'    $T    '{"y"}'     '{}'    $T     $T    $F    $F      $F     3     3    1
mk Step_fixed     '{A}'    '{c1}'    $T    '{"y"}'     '{}'    $T     $T    $F    $T      $F     3     3    1
mk Full_asis      '{A}'    '{c1}'    $T    '{"x","y"}' '{}'    $F     $F    $F    $F      $F     3     3    2
mk Full_fixed     '{A}'    '{c1}'    $T    '{"x","y"}' '{}'    $T     $T    $T    $T      $F     3     3    2
mk Two_fixed      '{A}'    '{c1,c2}' $F    '{"x"}'     '{}'    $T     $T    $T    $T      $F     2     2    1
mk Multi_case_asis  '{A,B}' '{c1}'   $F    '{"x"}'     '{}'    $F     $F    $F    $F      $F     2     2    0
mk Multi_case_first '{A,B}' '{c1}'   $F    '{"x"}'     '{}'    $T     $T    $T    $T      $F     2     2    0
mk Multi_step_asis  '{A,B}' '{c1}'   $T    '{"y"}'     '{}'    $F     $F    $F    $F      $F     1     2    0
mk Multi_step_first '{A,B}' '{c1}'   $T    '{"y"}'     '{}'    $T     $T    $T    $T      $F     1     2    0
# Two runtimes with a step and no fix has over 19 million states. Every property but TypeOK is
# violated within seconds, so TypeOK, which would need the whole search, is left out.
sed -i '' '/^    TypeOK$/d' Multi_step_asis.cfg
