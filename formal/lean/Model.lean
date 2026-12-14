/-
The static rules of the model (formal/MODEL.md), in Lean 4 core (no Mathlib).

One state at one timestamp. The derived relations are defined here once, over the definitions
of Ownership.lean, Undo.lean, Conflict.lean and Recursion.lean, and every theorem holds for
every state. The dynamic rules (K1, K5, K7 and recovery) are in formal/spec/Model.tla.

Check with:  ./check.sh          (compiles the five record files, then this one, silent on success)
             ./check.sh axioms   (prints the axioms every theorem of this file depends on)

What this file adds to the record files:
* `base`, `sealedRun`: the one deciding fact is the acceptance of a run. The base of a case is
  its newest accepted run. The case is finished when its base is done and asked to end the
  case, and that run is the sealed run. No seal row for a case exists.
* `caseRuns`: a finished case shows only its sealed run (A1 with A2).
* `Stands`, `Decided`: the levels of certainty, each a conjunct on the one before.
* `Declared`, `Asker`, `UndoAdmissible`: one stored table of declarations. An undo waits for
  every live case that asked for its target, itself or through a child (C1 with C2 and C3).
* `wants`, `pool`: a conflict counts what each live case wants for a key (D1, per case).
* `compensated`: an effect is compensated when the outbox has its undo confirmed.
* `yields`, `blocks`, `admissible`: the key as a lock that a failed or an unknown effect gives
  up to its reissue, and a failed effect to the version an operator's resolution names.
* `attempt`, `answer`: the two steps of the gate as functions of the outbox state, which an
  undo takes like any other effect. An `unknown` answer is not a refusal.
* `Asks`, `Waited`, `AskedUndo`: the undo of an effect that its owners ask for.
* `onUnknown`, `reissueArg`: what `ctx.act` does with an `unknown` effect, and what `reissue=`
  accepts.
* `classify`: the answer of an action body that raised, with the lists `retryable=` and
  `permanent=`.
* `undoStep`: `ctx.undo()` waits for the effects of its case that are in flight.
* `released`, `issue`: a maintained declaration of an effect the engine compensated declares
  its next issue. A commit reads no issue.
* `committed`, `keptByParent`, `keptBy`: a committed effect, and an effect a finished parent
  keeps for its child, is never an orphan. A parent keeps what the child's latest accepted run
  declares. `undoable` leaves out committed effects.
* `stopped`: a case that departed or that an operator stopped exists only if it finished.
* `claims`: an effect an ended case keeps, and an orphan being updated in place, hold no key.
* `endedFor`, `admitMarks`: an admission records the ended effects of its key, and a recorded
  effect never claims the key again.
* `updatable`, `undoWanted`: an effect is taken back once, by an undo or by an update.
* `Converts`: a conversion is recorded for a case that stands.
* `Acceptable`, `isTimedWait`: a run that waits only for time is accepted as a done run is, and
  a finished case still needs a done run.
* `outcome`: the output of the newest done run, which may be older than the base.
* `ReadRow`, `rolledBackOf`: a peek is a read that is no premise, and no rule compares it.
* `holdsOf`, `peekOf`: a run after a pending run holds the values it peeked in a scope whose
  premises did not move (DD41).
* `prune`: maintenance deletes the runs that are not owning runs, less the newest done run,
  and changes no relation.
* `Accept`, `sealOf`: a seal is a row of `accepted`, and its output is read from its run.
-/
import Kernel
import Ownership
import Undo
import Conflict
import Recursion

namespace MzAgents.Model
open MzAgents.Ownership

/-! ## State -/

/-- A recorded run. `run.accepted`: the Settler accepted it. `ends`: it asked to end its case.
`output`: what its body returned. -/
structure Rec where
  run : Ownership.Run
  ends : Bool := false
  output : Nat := 0

/-- The rows the static rules read.
`runs c`: the recorded runs of case `c`, newest first, runs recorded after it finished included.
`stopped c`: the row of `c` departed, or a `stop` fact names `c`.
`pastGate e`: the outbox has `e` attempting or confirmed, and `e` is not compensated.
`committed e`: the table `commitments` has `e`.
`keptByParent e`: the latest accepted run of a child declares `e`, and the parent finished with a
sealed run that declares the child (`keptBy`). -/
structure State where
  ids : List Nat
  runs : Nat → List Rec
  root : Nat → Bool
  stopped : Nat → Bool
  pastGate : Nat → Bool
  committed : Nat → Bool := fun _ => false
  keptByParent : Nat → Bool := fun _ => false

/-- The base of a case: its newest accepted run. -/
def base (rs : List Rec) : Option Rec := rs.find? fun r => fix.completed r.run

/-- The case seal is the acceptance of a done run that asked to end the case. A timed wait is
accepted and never ends its case. -/
def sealedRun (s : State) (c : Nat) : Option Ownership.Run :=
  match base (s.runs c) with
  | some r => if r.ends && r.run.isDone then some r.run else none
  | none => none

/-- The reads of a finished case are not live. -/
def asSealed (r : Ownership.Run) : Ownership.Run := { r with rolledBack := false }

/-- `case_runs`: the runs the engine reads. A finished case shows its sealed run and no other. -/
def caseRuns (s : State) (c : Nat) : List Ownership.Run :=
  match sealedRun s c with
  | some r => [asSealed r]
  | none => (s.runs c).map (·.run)

/-- The state as the record files read it. Every relation below is the fixed rule of
Ownership.lean over this world. -/
def world (s : State) : World where
  ids := s.ids
  runs := caseRuns s
  root := s.root
  finished := fun c => (sealedRun s c).isSome
  cancelled := fun c => s.stopped c && (sealedRun s c).isNone
  pastGate := s.pastGate

/-! ## The derived relations -/

/-- `cases`: the case exists. -/
def Cases (s : State) (c : Nat) : Prop := Live (world s) (childRel fix (world s)) c
/-- `owned`: case `c` has a declaration of effect `e`, held or not. -/
def owned (s : State) (c e : Nat) : Bool := ownRel fix (world s) c e
/-- `orphaned`: past the gate, no case that exists owns it, it is not committed, and no
finished parent keeps it. -/
def Orphaned (s : State) (e : Nat) : Prop :=
  Ownership.Orphaned (world s) (childRel fix (world s)) (ownRel fix (world s)) e ∧
    s.committed e = false ∧ s.keptByParent e = false
/-- `settled`. -/
def Settled (s : State) (c : Nat) : Prop := Ownership.Settled (world s) c
/-- The ownership conjuncts of `admissible`. -/
def Wanted (s : State) (e : Nat) : Prop := GateOpen fix (world s) e
/-- A case stands: settled, and its latest run is neither failed nor rolled back. -/
def Stands (s : State) (c : Nat) : Prop :=
  Settled s c ∧ newest (world s) c (fun n => n.status != .failed && !n.rolledBack) = true
/-- A case is decided: it stands, and its latest run is accepted. -/
def Decided (s : State) (c : Nat) : Prop := Stands s c ∧ newest (world s) c fix.completed = true

/-! ## The levels of certainty -/

/-- The levels nest: a decided case stands, a case that stands is settled, a settled case
exists. -/
theorem levels_nest (s : State) (c : Nat) :
    (Decided s c → Stands s c) ∧ (Stands s c → Settled s c) ∧ (Settled s c → Cases s c) :=
  ⟨fun h => h.1, fun h => h.1, fun h => settled_live fix (world s) c h⟩

/-- `Decided` is "settled, and the latest run is accepted, done or a timed wait, did not fail
and is not rolled back". -/
theorem decided_iff (s : State) (c : Nat) :
    Decided s c ↔
      Settled s c ∧ newest (world s) c (fun n => n.accepted && (n.isDone || n.timedWait) &&
        n.status != .failed && !n.rolledBack) = true := by
  unfold Decided Stands newest
  cases (world s).runs c with
  | nil => simp
  | cons n rest =>
    simp only [fix, Ownership.Run.isDone]
    cases n.status <;> cases n.rolledBack <;> cases n.accepted <;> cases n.timedWait <;> simp

/-! ## A finished case is its sealed run (A1, A2) -/

theorem asSealed_names (r : Ownership.Run) (e : Nat) : (asSealed r).names e = r.names e := rfl

theorem asSealed_completed (r : Ownership.Run) (h : fix.completed r = true) :
    fix.completed (asSealed r) = true := h

/-- The sealed run is accepted: the case seal is an acceptance. -/
theorem sealed_accepted (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r) :
    fix.completed r = true := by
  unfold sealedRun at hs
  cases hb : base (s.runs c) with
  | none => simp [hb] at hs
  | some q =>
    simp only [hb] at hs
    unfold base at hb
    have hq := List.find?_some hb
    split at hs
    · cases hs; exact hq
    · cases hs

/-- The sealed run is done: a finished case needs a done run. -/
theorem sealed_done (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r) :
    r.isDone = true := by
  unfold sealedRun at hs
  cases hb : base (s.runs c) with
  | none => simp [hb] at hs
  | some q =>
    simp only [hb] at hs
    split at hs
    · rename_i h
      cases hs
      simp only [Bool.and_eq_true] at h
      exact h.2
    · cases hs

/-- The owning run of a finished case is its sealed run, and no other. -/
theorem sealed_owning (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r) :
    Ownership.owning fix (caseRuns s c) = [asSealed r] := by
  simp [caseRuns, hs, Ownership.owning, asSealed_completed r (sealed_accepted s c r hs)]

/-- A finished case owns exactly what its sealed run names. -/
theorem sealed_owns (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r)
    (e : Nat) : owned s c e = r.names e := by
  simp [owned, ownRel, owns, ownAny, world, sealed_owning s c r hs, asSealed_names]

/-- A finished case exists whatever its parent declares, whatever its parent records after,
and whether or not its row departed or an operator stopped it: the case seal is a root. With
`sealed_owns`, a parent that drops a finished child withdraws nothing of it. -/
theorem finished_exists (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r) :
    Cases s c :=
  ⟨0, by simp [liveN, World.base, world, hs]⟩

/-- A case that departed or that an operator stopped, and that did not finish, does not exist
as a root: only a parent that exists could declare it. -/
theorem stopped_not_base (s : State) (c : Nat) (hx : s.stopped c = true) (hs : sealedRun s c = none) :
    (world s).base c = false := by
  simp [World.base, world, hx, hs]

/-- A finished case is decided: it stands, and it never keeps an undo waiting. -/
theorem finished_decided (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r) :
    Decided s c := by
  have hc := sealed_accepted s c r hs
  have hdone := sealed_done s c r hs
  have hset : Settled s c := ⟨0, by simp [liveN, World.base, world, hs]⟩
  refine ⟨⟨hset, ?_⟩, ?_⟩
  · simp only [Ownership.Run.isDone] at hdone
    simp only [newest, world, caseRuns, hs, asSealed]
    cases hst : r.status <;> simp [hst] at hdone ⊢
  · simpa [newest, world, caseRuns, hs] using asSealed_completed r hc

/-- No effect of a sealed run is an orphan, whatever was recorded after the seal. -/
theorem sealed_effect_not_orphan (s : State) (c : Nat) (r : Ownership.Run) (hc : c ∈ s.ids)
    (hs : sealedRun s c = some r)
    (e : Nat) (he : r.names e = true) : ¬ Orphaned s e := by
  rintro ⟨⟨_, h⟩, _⟩
  have := h c hc (finished_exists s c r hs)
  have ho : ownRel fix (world s) c e = r.names e := sealed_owns s c r hs e
  rw [ho, he] at this
  cases this

/-- Case `c` records one more run. -/
def State.record (s : State) (c : Nat) (r : Rec) : State :=
  { s with runs := fun x => if x = c then r :: s.runs x else s.runs x }

/-- A record accepts nothing, so it moves no base and writes no case seal. -/
theorem record_sealed (s : State) (c : Nat) (r : Rec) (ha : r.run.accepted = false) :
    sealedRun (s.record c r) = sealedRun s := by
  funext x
  have hc : fix.completed r.run = false := by simp [fix, ha]
  by_cases hx : x = c
  · subst hx; simp [sealedRun, base, State.record, hc]
  · simp [sealedRun, State.record, hx]

/-- A run recorded after the case seal changes nothing the engine reads. -/
theorem late_record_invisible (s : State) (c : Nat) (r : Rec) (ha : r.run.accepted = false)
    (h : (sealedRun s c).isSome = true) : world (s.record c r) = world s := by
  have h1 := record_sealed s c r ha
  have h2 : caseRuns (s.record c r) = caseRuns s := by
    funext x
    simp only [caseRuns, h1]
    by_cases hx : x = c
    · subst hx
      cases hs : sealedRun s x with
      | none => simp [hs] at h
      | some q => rfl
    · cases hs : sealedRun s x <;> simp [State.record, hx]
  simp only [world, h1, h2]
  rfl

/-- For an unfinished case the record is the record of Ownership.lean. -/
theorem record_world (s : State) (c : Nat) (r : Rec) (ha : r.run.accepted = false)
    (h : sealedRun s c = none) : world (s.record c r) = (world s).record c r.run := by
  have h1 := record_sealed s c r ha
  have h2 : caseRuns (s.record c r) = fun x => if x = c then r.run :: caseRuns s x else caseRuns s x := by
    funext x
    simp only [caseRuns, h1]
    by_cases hx : x = c
    · subst hx; simp [State.record, h]
    · cases hs : sealedRun s x <;> simp [State.record, hx]
  simp only [world, World.record, h1, h2]
  rfl

/-! ## Only an accepted run withdraws (A2, K3) -/

/-- A run with no acceptance withdraws nothing: no effect becomes an orphan when any case, at
any depth, records a run that is not accepted, done or not. -/
theorem unaccepted_orphans_nothing (s : State) (c : Nat) (r : Rec) (ha : r.run.accepted = false)
    (e : Nat) (h : Orphaned (s.record c r) e) : Orphaned s e := by
  cases hs : sealedRun s c with
  | some q =>
    have hw := late_record_invisible s c r ha (by simp [hs])
    have h1 := h.1
    rw [hw] at h1
    exact ⟨h1, h.2⟩
  | none =>
    have hw := record_world s c r ha hs
    have hc : fix.completed r.run = false := by simp [fix, ha]
    have h1 := h.1
    rw [hw] at h1
    exact ⟨tree_hold fix (world s) c r.run hc e h1, h.2⟩

/-- Withdrawal is a decision. If an effect is an orphan and a run the engine reads names it,
a newer run of that case that is accepted, and done or a timed wait, omits it, and so does
every run after. -/
theorem orphan_only_if_decided (s : State) (e : Nat) (h : Orphaned s e)
    (c : Nat) (hc : c ∈ s.ids) (hl : Cases s c) (r : Ownership.Run) (hr : r ∈ caseRuns s c)
    (hn : r.names e = true) :
    ∃ pre d post, caseRuns s c = pre ++ d :: post ∧ (d.isDone = true ∨ d.timedWait = true) ∧
      d.accepted = true ∧ d.names e = false ∧ (∀ x ∈ pre, x.names e = false) ∧ r ∈ post :=
  fix_orphan_only_if_decided (world s) e h.1 c hc hl r hr hn

/-! ## The gate's ownership conjuncts (A3, K4) -/

/-- An effect that may be admitted has a settled owner whose latest run names it, did not fail and
is not rolled back. This covers effects of reached sealed scopes. -/
theorem wanted_has_standing_owner (s : State) (e : Nat) (h : Wanted s e) :
    ∃ c ∈ s.ids, Settled s c ∧ ∃ n rest, caseRuns s c = n :: rest ∧
      n.status ≠ .failed ∧ n.rolledBack = false ∧ n.names e = true :=
  fix_gate_needs_valid_owner (world s) e h

/-- An effect every declaration of which is held, or is of an unsettled case, may not be admitted. -/
theorem held_never_wanted (s : State) (e : Nat)
    (h : ∀ c ∈ s.ids, Settled s c → unheld fix (·.names e) (caseRuns s c) = false) :
    ¬ Wanted s e :=
  held_never_admits fix (world s) e h

/-! ## Undo (C1, C2, K4, K6) -/

/-- One row of the stored table `declared`: a case declared an effect, or a child. -/
inductive Decl where
  | effect (e c : Nat)
  | child (p c : Nat)
  deriving DecidableEq

abbrev Declared := List Decl

/-- The effect rows of `declared`, as the undo order of Undo.lean reads them. -/
def effectRows (d : Declared) : Undo.Declared :=
  d.filterMap fun
    | .effect e c => some (e, c)
    | .child _ _ => none

/-- Every case that asked for effect `e`: it declared `e`, or it declared a child that asked. -/
inductive Asker (d : Declared) (e : Nat) : Nat → Prop
  | direct {c : Nat} : .effect e c ∈ d → Asker d e c
  | parent {p c : Nat} : .child p c ∈ d → Asker d e c → Asker d e p

/-- The undo of orphan `o` may be admitted: it is an orphan, it is next in the order among the
orphans one case declared with it, and every case that asked for it and still exists is
decided. -/
def UndoAdmissible (d : Declared) (s : State) (os : List Undo.Orphan) (o : Undo.Orphan) : Prop :=
  Orphaned s o.id ∧ Undo.undoCase (Undo.relTable (effectRows d)) os o = true ∧
    ∀ c ∈ s.ids, Asker d o.id c → Cases s c → Decided s c

/-- K4 for undo: no undo while a case that declared the target exists and is unsettled. -/
theorem no_undo_for_unsettled_declarer (d : Declared) (s : State)
    (os : List Undo.Orphan) (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (hd : .effect o.id c ∈ d)
    (hl : Cases s c) (hu : ¬ Settled s c) : ¬ UndoAdmissible d s os o :=
  fun h => hu (h.2.2 c hc (Asker.direct hd) hl).1.1

/-- K4 for undo, one level up: no undo while a parent of a declarer exists and is not decided.
The declarer need not exist any longer: an accepted run of the parent may have dropped it. -/
theorem no_undo_while_parent_redecides (d : Declared) (s : State)
    (os : List Undo.Orphan) (o : Undo.Orphan) (p c : Nat) (hp : p ∈ s.ids) (hk : .child p c ∈ d)
    (hd : .effect o.id c ∈ d) (hl : Cases s p) (hu : ¬ Decided s p) : ¬ UndoAdmissible d s os o :=
  fun h => hu (h.2.2 p hp (Asker.parent hk (Asker.direct hd)) hl)

/-- And at any depth: every case on a chain of child declarations down to a declarer. -/
theorem no_undo_while_asker_undecided (d : Declared) (s : State)
    (os : List Undo.Orphan) (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (ha : Asker d o.id c)
    (hl : Cases s c) (hu : ¬ Decided s c) : ¬ UndoAdmissible d s os o :=
  fun h => hu (h.2.2 c hc ha hl)

/-- A decided case has a latest run that is accepted, done or a timed wait, did not fail and
is not rolled back. -/
theorem decided_latest (s : State) (c : Nat) (h : Decided s c) :
    ∃ n rest, caseRuns s c = n :: rest ∧ (n.isDone = true ∨ n.timedWait = true) ∧
      n.accepted = true ∧ n.status ≠ .failed ∧ n.rolledBack = false := by
  obtain ⟨_, hn⟩ := (decided_iff s c).mp h
  unfold newest at hn
  simp only [world] at hn
  cases hr : caseRuns s c with
  | nil => simp [hr] at hn
  | cons n rest =>
    simp only [hr, Bool.and_eq_true, Bool.or_eq_true, bne_iff_ne, ne_eq, Bool.not_eq_true'] at hn
    exact ⟨n, rest, rfl, hn.1.1.2, hn.1.1.1, hn.1.2, hn.2⟩

/-- Newest first: an orphan waits for every orphan one case declared with it that is in flight
or was confirmed later. -/
theorem undo_newest_first (d : Declared) (s : State) (os : List Undo.Orphan)
    (o n : Undo.Orphan) (hn : n ∈ os) (hne : n.id ≠ o.id) (hu : n.hasUndo = true)
    (hr : Undo.relTable (effectRows d) n.id o.id = true)
    (hl : n.confirmed = false ∨ n.later o = true) : ¬ UndoAdmissible d s os o := by
  intro h
  have := Undo.older_waits (Undo.relTable (effectRows d)) os o n hn hne hu hr hl
  rw [h.2.1] at this
  cases this

/-- At most one of two orphans one case declared may be undone at a time. -/
theorem undo_one_at_a_time (d : Declared) (s : State) (os : List Undo.Orphan)
    (a b : Undo.Orphan) (ha : a ∈ os) (hb : b ∈ os)
    (hab : Undo.relTable (effectRows d) a.id b.id = true)
    (ua : UndoAdmissible d s os a) (ub : UndoAdmissible d s os b) : a.id = b.id :=
  Undo.one_at_a_time _ os a b ha hb hab (Undo.relTable_symm _ _ _ hab) ua.2.1 ub.2.1

/-! ## Maintenance is a deletion that changes no relation -/

/-- Maintenance deletes runs of one case. -/
def State.prune (s : State) (c : Nat) (kept : List Rec) : State :=
  { s with runs := fun x => if x = c then kept else s.runs x }

/-- The base is the newest accepted run, whatever was recorded before it. -/
theorem base_older (pre post : List Rec) (d : Rec) (hd : fix.completed d.run = true) :
    base (pre ++ d :: post) = base (pre ++ [d]) := by
  induction pre with
  | nil => simp [base, hd]
  | cons r t ih =>
    unfold base at ih ⊢
    cases hc : fix.completed r.run <;> simp [List.find?, hc, ih]

/-- The base is the newest accepted run, whatever was recorded after it. -/
theorem base_newer (pre post : List Rec) (d : Rec) (hd : fix.completed d.run = true)
    (hp : ∀ x ∈ pre, fix.completed x.run = false) : base (pre ++ d :: post) = some d := by
  induction pre with
  | nil => simp [base, hd]
  | cons r t ih =>
    have hr := hp r (by simp)
    have ht := ih (fun x hx => hp x (by simp [hx]))
    unfold base at ht ⊢
    simp [hr, ht]

theorem liveN_congr (w w' : World) (D D' : Nat → Nat → Bool) (hi : w'.ids = w.ids)
    (hb : ∀ c, w'.base c = w.base c) (hx : ∀ c, w'.cancelled c = w.cancelled c)
    (hD : ∀ p c, D' p c = D p c) (n : Nat) : ∀ c, liveN w' D' n c = liveN w D n c := by
  induction n with
  | zero => intro c; simp [liveN, hb]
  | succ n ih => intro c; simp [liveN, hb, hx, hi, ih, hD]

theorem head_append_cons (pre : List Ownership.Run) (d : Ownership.Run) (post : List Ownership.Run) :
    (pre ++ d :: post).head? = (pre ++ [d]).head? := by
  cases pre <;> rfl

/-- What every relation reads of a case's runs: its owning runs and its latest run. Maintenance
keeps the runs from the latest to the base, and any runs `k` older than the base. -/
theorem prune_runs (s : State) (c : Nat) (pre post k : List Rec) (d : Rec)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d.run = true) (x : Nat) :
    sealedRun (s.prune c (pre ++ d :: k)) x = sealedRun s x ∧
    Ownership.owning fix (caseRuns (s.prune c (pre ++ d :: k)) x) =
      Ownership.owning fix (caseRuns s x) ∧
    (caseRuns (s.prune c (pre ++ d :: k)) x).head? = (caseRuns s x).head? := by
  by_cases hx : x = c
  · subst hx
    have h1 : sealedRun (s.prune x (pre ++ d :: k)) x = sealedRun s x := by
      simp [sealedRun, State.prune, hr, base_older pre post d hd, base_older pre k d hd]
    refine ⟨h1, ?_⟩
    simp only [caseRuns, h1]
    cases hs : sealedRun s x with
    | some q => simp
    | none =>
      simp only [State.prune, if_true, hr, List.map_append, List.map_cons]
      rw [older_runs_irrelevant fix _ (k.map (·.run)) d.run hd,
        older_runs_irrelevant fix _ (post.map (·.run)) d.run hd]
      exact ⟨rfl, by cases pre <;> rfl⟩
  · simp [caseRuns, sealedRun, State.prune, hx]

theorem newest_eq_head (w : World) (c : Nat) (f : Ownership.Run → Bool) :
    newest w c f = match (w.runs c).head? with | some n => f n | none => false := by
  unfold newest
  cases w.runs c <;> rfl

theorem commitsChild_eq_head (w : World) (p c : Nat) :
    commitsChild w p c = match (w.runs p).head? with
      | some n => n.status != .failed && !n.rolledBack && n.spawns c
      | none => false := by
  unfold commitsChild
  cases w.runs p <;> rfl

/-- Deleting the runs older than the base changes which cases exist, which are settled, stand
and are decided, what each owns and which effects are orphans not at all. With
`Undo.maintenance_keeps_cases` for the undo order, which reads a stored table, maintenance
changes no outcome. -/
theorem prune_invisible (s : State) (c : Nat) (pre post k : List Rec) (d : Rec)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d.run = true) :
    let s' := s.prune c (pre ++ d :: k)
    (∀ x e, owned s' x e = owned s x e) ∧
    (∀ x, Cases s' x ↔ Cases s x) ∧
    (∀ x, Settled s' x ↔ Settled s x) ∧
    (∀ e, Orphaned s' e ↔ Orphaned s e) ∧
    (∀ x, Stands s' x ↔ Stands s x) ∧
    (∀ x, Decided s' x ↔ Decided s x) := by
  intro s'
  have hp := fun x => (prune_runs s c pre post k d hr hd x).2
  have hfin : ∀ x, (world s').finished x = (world s).finished x := by
    intro x
    simp only [world]
    rw [(prune_runs s c pre post k d hr hd x).1]
  have hcan : ∀ x, (world s').cancelled x = (world s).cancelled x := by
    intro x
    simp only [world]
    rw [(prune_runs s c pre post k d hr hd x).1]
    rfl
  have hown : ∀ (f : Ownership.Run → Bool) x, ownAny fix f ((world s').runs x) = ownAny fix f ((world s).runs x) := by
    intro f x
    simp only [ownAny, world]
    rw [(hp x).1]
  have hD : ∀ p x, childRel fix (world s') p x = childRel fix (world s) p x :=
    fun p x => hown _ p
  have hO : ∀ x e, ownRel fix (world s') x e = ownRel fix (world s) x e :=
    fun x e => hown _ x
  have hC : ∀ p x, commitsChild (world s') p x = commitsChild (world s) p x := by
    intro p x
    rw [commitsChild_eq_head, commitsChild_eq_head]
    simp only [world]
    rw [(hp p).2]
  have hN : ∀ x f, newest (world s') x f = newest (world s) x f := by
    intro x f
    rw [newest_eq_head, newest_eq_head]
    simp only [world]
    rw [(hp x).2]
  have hlive : ∀ n x, liveN (world s') (childRel fix (world s')) n x =
      liveN (world s) (childRel fix (world s)) n x :=
    liveN_congr _ _ _ _ rfl (fun x => by simp only [World.base, hfin, hcan]; rfl) (fun x => hcan x) hD
  have hset : ∀ n x, liveN (world s') (commitsChild (world s')) n x =
      liveN (world s) (commitsChild (world s)) n x :=
    liveN_congr _ _ _ _ rfl (fun x => by simp only [World.base, hfin, hcan]; rfl) (fun x => hcan x) hC
  have hCases : ∀ x, Cases s' x ↔ Cases s x := by
    intro x
    simp only [Cases, Live, hlive]
  have hSettled : ∀ x, Settled s' x ↔ Settled s x := by
    intro x
    simp only [Settled, Ownership.Settled, Live, hset]
  refine ⟨hO, hCases, hSettled, ?_, ?_, ?_⟩
  · intro e
    simp only [Orphaned, Ownership.Orphaned, Live, hlive, hO]
    rfl
  · intro x
    simp only [Stands, hSettled, hN]
  · intro x
    simp only [Decided, Stands, hSettled, hN]

/-! ## The outcome of a case -/

/-- The output of the newest done run. -/
def outcomeOf (rs : List Rec) : Option Nat := (rs.find? (·.run.isDone)).map (·.output)

/-- `outcome(c)`: the result of a finished case, else the output of its newest done run, which
may be older than its base. -/
def outcome (s : State) (c : Nat) : Option Nat :=
  match base (s.runs c) with
  | some r => if r.ends && r.run.isDone then some r.output else outcomeOf (s.runs c)
  | none => outcomeOf (s.runs c)

/-- The runs older than the base that `stale` keeps: the newest done run, when no run from the
latest to the base is done. -/
def keepDone (pre : List Rec) (d : Rec) (post : List Rec) : List Rec :=
  if (pre ++ [d]).any (·.run.isDone) then [] else (post.find? (·.run.isDone)).toList

theorem find_append_none {α : Type} (p : α → Bool) (l m : List α) (h : l.find? p = none) :
    (l ++ m).find? p = m.find? p := by
  simp [List.find?_append, h]

theorem find_append_some {α : Type} (p : α → Bool) (l m : List α) (y : α) (h : l.find? p = some y) :
    (l ++ m).find? p = some y := by
  simp [List.find?_append, h]

theorem find_keepDone (pre post : List Rec) (d : Rec) :
    (pre ++ d :: keepDone pre d post).find? (·.run.isDone) =
      (pre ++ d :: post).find? (·.run.isDone) := by
  have e1 : pre ++ d :: keepDone pre d post = (pre ++ [d]) ++ keepDone pre d post := by simp
  have e2 : pre ++ d :: post = (pre ++ [d]) ++ post := by simp
  rw [e1, e2]
  cases ha : (pre ++ [d]).any (·.run.isDone)
  · have hn : (pre ++ [d]).find? (·.run.isDone) = none := by
      rw [List.find?_eq_none]
      intro x hx
      have := List.any_eq_false.mp ha x hx
      simpa using this
    rw [find_append_none _ _ _ hn, find_append_none _ _ _ hn]
    simp only [keepDone, ha, Bool.false_eq_true, if_false]
    cases hf : post.find? (·.run.isDone) with
    | none => rfl
    | some y =>
      have hy : y.run.isDone = true := by simpa using List.find?_some hf
      simp [hy]
  · obtain ⟨x, hx, hxd⟩ := List.any_eq_true.mp ha
    cases hf : (pre ++ [d]).find? (·.run.isDone) with
    | none =>
      rw [List.find?_eq_none] at hf
      exact absurd hxd (hf x hx)
    | some y => rw [find_append_some _ _ _ _ hf, find_append_some _ _ _ _ hf]

/-- Deleting the stale runs changes which cases exist, which are settled, stand and are
decided, what each owns, which effects are orphans, and the outcome of every case not at all.
The stale runs are the runs older than the base, less the newest done run, which the outcome
reads. With `Undo.maintenance_keeps_cases` for the undo order, which reads a stored table,
maintenance changes no outcome. -/
theorem maintenance_invisible (s : State) (c : Nat) (pre post : List Rec) (d : Rec)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d.run = true) :
    let s' := s.prune c (pre ++ d :: keepDone pre d post)
    (∀ x e, owned s' x e = owned s x e) ∧
    (∀ x, Cases s' x ↔ Cases s x) ∧
    (∀ x, Settled s' x ↔ Settled s x) ∧
    (∀ e, Orphaned s' e ↔ Orphaned s e) ∧
    (∀ x, Stands s' x ↔ Stands s x) ∧
    (∀ x, Decided s' x ↔ Decided s x) ∧
    (∀ x, outcome s' x = outcome s x) := by
  intro s'
  refine ⟨?_, ?_⟩
  · exact (prune_invisible s c pre post (keepDone pre d post) d hr hd).1
  refine ⟨(prune_invisible s c pre post (keepDone pre d post) d hr hd).2.1,
    (prune_invisible s c pre post (keepDone pre d post) d hr hd).2.2.1,
    (prune_invisible s c pre post (keepDone pre d post) d hr hd).2.2.2.1,
    (prune_invisible s c pre post (keepDone pre d post) d hr hd).2.2.2.2.1,
    (prune_invisible s c pre post (keepDone pre d post) d hr hd).2.2.2.2.2, ?_⟩
  intro x
  by_cases hx : x = c
  · subst hx
    have hb : base (pre ++ d :: keepDone pre d post) = base (pre ++ d :: post) := by
      rw [base_older pre _ d hd, base_older pre post d hd]
    have ho : outcomeOf (pre ++ d :: keepDone pre d post) = outcomeOf (pre ++ d :: post) := by
      simp only [outcomeOf, find_keepDone]
    simp only [outcome, s', State.prune, if_true, hr, hb, ho]
  · simp [outcome, s', State.prune, hx]

/-! ## A run that waits only for time (DD38) -/

/-- A key of a pending run's `suspended_on`: an `after:` key, read with its `fire_at`, or any
other key. -/
inductive WaitKey where
  | timer (fireAt : Nat)
  | other
  deriving DecidableEq

/-- What a pending run waits on: the keys of `suspended_on`, and its `read_at`. -/
structure Suspension where
  keys : List WaitKey
  readAt : Nat

/-- The key is a timer whose deadline is after `read_at`. -/
def WaitKey.ahead (readAt : Nat) : WaitKey → Bool
  | .timer d => decide (readAt < d)
  | .other => false

/-- A timed wait: a pending run whose `suspended_on` holds only timers, each read with a
deadline after the run's `read_at`. A run's field `timedWait` is this test (`WaitsAs`). -/
def isTimedWait (st : Ownership.Status) (sp : Suspension) : Bool :=
  st == .pending && !sp.keys.isEmpty && sp.keys.all (·.ahead sp.readAt)

/-- The field `timedWait` of a run is the rule applied to what the run waits on. -/
def WaitsAs (r : Ownership.Run) (sp : Suspension) : Prop := r.timedWait = isTimedWait r.status sp

/-- `acceptable(c, '')`: `c` stands, is not decided and not finished, and its latest run is
done or a timed wait. -/
def Acceptable (s : State) (c : Nat) : Prop :=
  Stands s c ∧ ¬ Decided s c ∧ sealedRun s c = none ∧
    newest (world s) c (fun n => n.isDone || n.timedWait) = true

/-- The recheck of the Settler: the case is settled and not finished, and its latest run is done
or a timed wait, has no acceptance, did not fail and is not rolled back. -/
theorem acceptable_iff (s : State) (c : Nat) :
    Acceptable s c ↔
      Settled s c ∧ sealedRun s c = none ∧
        newest (world s) c (fun n => (n.isDone || n.timedWait) && !n.accepted &&
          n.status != .failed && !n.rolledBack) = true := by
  unfold Acceptable Decided Stands newest
  cases (world s).runs c with
  | nil => simp
  | cons n rest =>
    simp only [fix, Ownership.Run.isDone]
    rcases n with ⟨st, rb, acc, tw, ef, fx, ch⟩
    cases st <;> cases rb <;> cases acc <;> cases tw <;> simp_all

/-- A wait on anything but timers is no timed wait. -/
theorem mixed_wait_not_timed (st : Ownership.Status) (sp : Suspension) (h : WaitKey.other ∈ sp.keys) :
    isTimedWait st sp = false := by
  unfold isTimedWait
  have : sp.keys.all (·.ahead sp.readAt) = false :=
    List.all_eq_false.mpr ⟨.other, h, by simp [WaitKey.ahead]⟩
  simp [this]

/-- A wait on a timer whose deadline is at or before `read_at` is no timed wait. -/
theorem past_due_not_timed (st : Ownership.Status) (sp : Suspension) (d : Nat)
    (h : WaitKey.timer d ∈ sp.keys) (hd : d ≤ sp.readAt) : isTimedWait st sp = false := by
  unfold isTimedWait
  have : sp.keys.all (·.ahead sp.readAt) = false :=
    List.all_eq_false.mpr ⟨.timer d, h, by simp [WaitKey.ahead]; omega⟩
  simp [this]

/-- A latest run pending on a timer and on another key, an observation, an approval or a
`race:` key, is not acceptable: it holds what earlier runs declared. -/
theorem mixed_wait_not_acceptable (s : State) (c : Nat) (n : Ownership.Run)
    (rest : List Ownership.Run) (sp : Suspension) (hr : caseRuns s c = n :: rest)
    (hp : n.status = .pending) (hw : WaitsAs n sp) (hm : WaitKey.other ∈ sp.keys) :
    ¬ Acceptable s c := by
  intro ⟨_, _, _, h⟩
  simp only [newest, world, hr, Ownership.Run.isDone, hp] at h
  rw [hw, mixed_wait_not_timed _ sp hm] at h
  simp at h

/-- `current` of an `after:` key, as both engines serve it: present once the clock reached
the deadline of the latest run's read of it. -/
def timerPresent (fireAt now : Nat) : Bool := decide (fireAt ≤ now)

/-- A read of a timer: whether it was present, and the deadline it carries. -/
structure TimerRead where
  present : Bool
  fireAt : Nat

/-- The read differs from `current` at `now`, once its run is the latest run. -/
def timerChanged (rd : TimerRead) (now : Nat) : Bool := rd.present != timerPresent rd.fireAt now

/-- A latest run that read its timer absent with a deadline at or before its `read_at` is
rolled back at every instant from its read on: its record makes the key present. It is never
accepted, and its re-run reads the timer present. -/
theorem past_due_wait_rolled_back (rd : TimerRead) (readAt now : Nat) (ha : rd.present = false)
    (hd : rd.fireAt ≤ readAt) (hn : readAt ≤ now) : timerChanged rd now = true := by
  simp [timerChanged, timerPresent, ha]
  omega

/-- What a body declares: effects and children. -/
structure Decls where
  effects : List Nat := []
  children : List Nat := []
  deriving DecidableEq

def Decls.append (a b : Decls) : Decls := ⟨a.effects ++ b.effects, a.children ++ b.children⟩

/-- A body around one timer, as functions of the snapshot: what it declares before the timer
and after it, and whether the timer is present. -/
structure TimerBody (Snap : Type) where
  pre : Snap → Decls
  post : Snap → Decls
  fired : Snap → Bool

/-- The body that awaits the timer: on an absent timer the run ends pending. -/
def awaited {Snap : Type} (b : TimerBody Snap) (σ : Snap) : Status × Decls :=
  if b.fired σ then (.done, (b.pre σ).append (b.post σ)) else (.pending, b.pre σ)

/-- The body that reads the timer with `fired` and returns when it has not fired. -/
def firedForm {Snap : Type} (b : TimerBody Snap) (σ : Snap) : Status × Decls :=
  if b.fired σ then (.done, (b.pre σ).append (b.post σ)) else (.done, b.pre σ)

/-- On every snapshot in which the timer is absent, the awaited body and the body that reads
`fired` and returns declare the same effects and children. They differ in the status alone,
and a timed wait is accepted as the done run is. -/
theorem wait_declares_as_fired {Snap : Type} (b : TimerBody Snap) (σ : Snap)
    (h : b.fired σ = false) : (awaited b σ).2 = (firedForm b σ).2 := by
  simp [awaited, firedForm, h]

/-- A case decided on its latest run, a timed wait included, owns exactly what that run
declares and reaches. -/
theorem wait_base_owns_run (s : State) (c : Nat) (n : Ownership.Run) (rest : List Ownership.Run)
    (h : Decided s c) (hr : caseRuns s c = n :: rest) (e : Nat) : owned s c e = n.names e := by
  have hc : fix.completed n = true := by
    have := h.2
    simpa [newest, world, hr] using this
  simp [owned, ownRel, owns, ownAny, world, hr, Ownership.owning, hc]

/-- The Settler accepts the latest run of case `c`. -/
def State.accept (s : State) (c : Nat) : State :=
  { s with runs := fun x =>
      if x = c then
        match s.runs x with
        | [] => []
        | r :: rest => { r with run := { r.run with accepted := true } } :: rest
      else s.runs x }

/-- Accepting a timed wait changes no outcome: the outcome is the output of the newest done
run, and a waiting body returned nothing. -/
theorem outcome_survives_wait (s : State) (c : Nat) (n : Rec) (rest : List Rec)
    (hr : s.runs c = n :: rest) (hs : sealedRun s c = none) (hw : n.run.timedWait = true)
    (hd : n.run.isDone = false) (x : Nat) : outcome (s.accept c) x = outcome s x := by
  by_cases hx : x = c
  · subst hx
    have hacc : (s.accept x).runs x = { n with run := { n.run with accepted := true } } :: rest := by
      simp [State.accept, hr]
    have hb' : base ((s.accept x).runs x) = some { n with run := { n.run with accepted := true } } := by
      rw [hacc]
      simp [base, fix, hw]
    have hof : outcomeOf ((s.accept x).runs x) = outcomeOf (s.runs x) := by
      rw [hacc, hr]
      have hd' : ({ n.run with accepted := true } : Ownership.Run).isDone = false := hd
      simp only [outcomeOf, List.find?, hd', hd]
    have hold : outcome s x = outcomeOf (s.runs x) := by
      unfold outcome
      unfold sealedRun at hs
      cases hb : base (s.runs x) with
      | none => rfl
      | some r =>
        rw [hb] at hs
        simp only at hs ⊢
        split at hs
        · cases hs
        · rename_i h
          simp [h]
    rw [hold, ← hof]
    have hd' : ({ n.run with accepted := true } : Ownership.Run).isDone = false := hd
    simp only [outcome, hb', hd', Bool.and_false, Bool.false_eq_true, if_false]
  · simp [outcome, State.accept, hx]

/-! ## A read that is no premise (DD39) -/

/-- One read of a run: the key, the value seen, and whether it is a premise. A peek is a read
that is no premise. -/
structure ReadRow where
  key : Nat
  seen : Nat
  premise : Bool
  /-- The step or iteration the read was made in, as a path; `[]` is the body. -/
  scope : List Nat := []

/-- `rollback`: some premise of the run differs from `current`. A peek is never compared. -/
def rolledBackOf (reads : List ReadRow) (cur : Nat → Nat) : Bool :=
  reads.any fun r => r.premise && r.seen != cur r.key

/-- The latest run of each case is validated against `current`: its flag `rolledBack` is
computed from its reads. -/
def State.validate (s : State) (rd : Nat → List ReadRow) (cur : Nat → Nat) : State :=
  { s with runs := fun c =>
      match s.runs c with
      | [] => []
      | r :: rest => { r with run := { r.run with rolledBack := rolledBackOf (rd c) cur } } :: rest }

/-- `due(c)`: the case exists, is unfinished, and has no run or a rolled back latest run. -/
def Due (s : State) (c : Nat) : Prop :=
  Cases s c ∧ sealedRun s c = none ∧ (caseRuns s c = [] ∨ newest (world s) c (·.rolledBack) = true)

theorem rolledBackOf_peek (reads : List ReadRow) (cur : Nat → Nat) (k v : Nat)
    (hk : ∀ r ∈ reads, r.key = k → r.premise = false) :
    rolledBackOf reads (fun x => if x = k then v else cur x) = rolledBackOf reads cur := by
  unfold rolledBackOf
  induction reads with
  | nil => rfl
  | cons r t ih =>
    have ht := ih (fun x hx => hk x (by simp [hx]))
    simp only [List.any_cons, ht]
    by_cases hr : r.key = k
    · have hp := hk r (by simp) hr
      simp [hp]
    · simp [hr]

/-- Changing the current value of a key that the latest run of every case only peeked changes
none of `rolled_back`, `stands`, `decided`, `valid`, `acceptable` and `due`. -/
theorem peek_not_live (s : State) (rd : Nat → List ReadRow) (cur : Nat → Nat) (k v : Nat)
    (hk : ∀ c, ∀ r ∈ rd c, r.key = k → r.premise = false) :
    let s₁ := s.validate rd cur
    let s₂ := s.validate rd (fun x => if x = k then v else cur x)
    (∀ c f, newest (world s₂) c f = newest (world s₁) c f) ∧
    (∀ c, Stands s₂ c ↔ Stands s₁ c) ∧ (∀ c, Decided s₂ c ↔ Decided s₁ c) ∧
    (∀ e, Wanted s₂ e ↔ Wanted s₁ e) ∧ (∀ c, Acceptable s₂ c ↔ Acceptable s₁ c) ∧
    (∀ c, Due s₂ c ↔ Due s₁ c) := by
  intro s₁ s₂
  have h : s₂ = s₁ := by
    simp only [s₁, s₂, State.validate, rolledBackOf_peek _ cur k v (hk _)]
  rw [h]
  exact ⟨fun _ _ => rfl, fun _ => Iff.rfl, fun _ => Iff.rfl, fun _ => Iff.rfl, fun _ => Iff.rfl,
    fun _ => Iff.rfl⟩

/-- The peeks of the latest run made in scope `sc` hold (DD41): the run was pending, and no premise
made in `sc` or a scope inside it differs from `current`, other than a key it waited on. A peek is
never compared. In the body (`sc = []`) every premise counts. -/
def holdsOf (reads : List ReadRow) (waited : Nat → Bool) (cur : Nat → Nat) (sc : List Nat) : Bool :=
  reads.all fun r => !r.premise || waited r.key || r.seen == cur r.key || !sc.isPrefixOf r.scope

/-- The value the next run peeks for `k` in scope `sc`: the value the latest run peeked there when
its peeks in `sc` hold, else `current`. -/
def peekOf (reads : List ReadRow) (waited : Nat → Bool) (cur : Nat → Nat) (k : Nat) (sc : List Nat) :
    Nat :=
  if holdsOf reads waited cur sc then
    match reads.find? (fun r => !r.premise && r.key == k && r.scope == sc) with
    | some r => r.seen
    | none => cur k
  else cur k

/-- A key `j` whose premises were all made outside `sc` does not decide whether the peeks of `sc`
hold: a later message, read by the body, leaves an iteration's peeks held. A key the run only
peeked is such a key. -/
theorem holdsOf_outside (reads : List ReadRow) (waited : Nat → Bool) (cur : Nat → Nat) (sc : List Nat)
    (j v : Nat) (hj : ∀ r ∈ reads, r.key = j → r.premise = true → sc.isPrefixOf r.scope = false) :
    holdsOf reads waited (fun x => if x = j then v else cur x) sc = holdsOf reads waited cur sc := by
  unfold holdsOf
  induction reads with
  | nil => rfl
  | cons r t ih =>
    have ht := ih (fun x hx => hj x (by simp [hx]))
    simp only [List.all_cons, ht]
    by_cases hr : r.key = j
    · cases hp : r.premise
      · simp
      · have hs := hj r (by simp) hr hp
        simp [hs]
    · simp [hr]

/-- A peek holds while its scope's premises stay: when the peeks of `sc` hold, a key `j` read only
outside `sc`, or only peeked, may change, and the next run still peeks in `sc` the value the latest
run saw there. -/
theorem continue_holds_peeks (reads : List ReadRow) (waited : Nat → Bool) (cur : Nat → Nat)
    (k : Nat) (sc : List Nat) (j v : Nat) (r : ReadRow)
    (hj : ∀ x ∈ reads, x.key = j → x.premise = true → sc.isPrefixOf x.scope = false)
    (hr : reads.find? (fun x => !x.premise && x.key == k && x.scope == sc) = some r)
    (hc : holdsOf reads waited cur sc = true) :
    peekOf reads waited (fun x => if x = j then v else cur x) k sc = r.seen := by
  simp only [peekOf, holdsOf_outside reads waited cur sc j v hj, hc, hr, if_true]

/-- Deleting the runs recorded after the case seal changes nothing the engine reads. With
`maintenance_invisible`: the stale runs are the recorded runs that are not owning runs. -/
theorem late_maintenance_invisible (s : State) (c : Nat) (pre post : List Rec) (d : Rec)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d.run = true) (he : d.ends = true)
    (hdn : d.run.isDone = true)
    (hp : ∀ x ∈ pre, fix.completed x.run = false) : world (s.prune c (d :: post)) = world s := by
  have hb : base (d :: post) = some d := base_newer [] post d hd (by simp)
  have h1 : sealedRun (s.prune c (d :: post)) = sealedRun s := by
    funext x
    by_cases hx : x = c
    · subst hx; simp [sealedRun, State.prune, hr, base_newer pre post d hd hp, hb]
    · simp [sealedRun, State.prune, hx]
  have h2 : caseRuns (s.prune c (d :: post)) = caseRuns s := by
    funext x
    simp only [caseRuns, h1]
    by_cases hx : x = c
    · subst hx
      have : sealedRun s x = some d.run := by
        simp [sealedRun, hr, base_newer pre post d hd hp, he, hdn]
      simp [this]
    · cases hs : sealedRun s x <;> simp [State.prune, hx]
  simp only [world, h1, h2]
  rfl

/-! ## Conflicts: what each case wants for a key (D1) -/

/-- The effects of a run on key `k`. -/
def onKey (keyOf : Nat → Nat) (k : Nat) (r : Ownership.Run) : List Nat :=
  (r.effects ++ r.fixed).filter fun e => keyOf e == k

/-- What a case wants for key `k`: what its latest run names for `k`, else what it still
holds. A case never contends with itself over a version its latest run replaced. -/
def wants (keyOf : Nat → Nat) (k : Nat) : List Ownership.Run → List Nat
  | [] => []
  | n :: rest =>
    if (onKey keyOf k n).isEmpty then (Ownership.owning fix (n :: rest)).flatMap (onKey keyOf k)
    else onKey keyOf k n

/-- The latest run of the case stands and names `e`. -/
def stands (rs : List Ownership.Run) (e : Nat) : Bool :=
  match rs with
  | [] => false
  | n :: _ => n.status != .failed && !n.rolledBack && n.names e

/-- The versions that contend for key `k`: what each case of `live` wants for it, left out once
it is through the gate or compensated (`alive e = false`). -/
def pool (s : State) (live : List Nat) (keyOf : Nat → Nat) (alive : Nat → Bool) (k : Nat) :
    Conflict.World :=
  live.flatMap fun c =>
    ((wants keyOf k (caseRuns s c)).filter alive).map fun e =>
      { owner := c, eff := e, key := k, ready := 0, valid := stands (caseRuns s c) e }

/-- The conflict conjunct of `admissible` under `on_conflict = hold`. -/
def uncontested (s : State) (live : List Nat) (keyOf : Nat → Nat) (alive : Nat → Bool)
    (res : Conflict.Resolution) (e : Nat) : Bool :=
  Conflict.admissibleF (pool s live keyOf alive (keyOf e)) .hold res e (keyOf e)

/-- A latest run that names a version of the key is all its case wants for the key, whatever
older owning runs hold. So a pending run that changed a version, or declared a reissue, does
not block itself. -/
theorem wants_latest (keyOf : Nat → Nat) (k : Nat) (n : Ownership.Run) (rest : List Ownership.Run)
    (h : (onKey keyOf k n).isEmpty = false) : wants keyOf k (n :: rest) = onKey keyOf k n := by
  simp [wants, h]

/-- A latest run that names nothing for the key leaves the case wanting what it holds. -/
theorem wants_held (keyOf : Nat → Nat) (k : Nat) (n : Ownership.Run) (rest : List Ownership.Run)
    (h : (onKey keyOf k n).isEmpty = true) :
    wants keyOf k (n :: rest) = (Ownership.owning fix (n :: rest)).flatMap (onKey keyOf k) := by
  simp [wants, h]

/-- No last-writer-wins: an effect that passes the conflict conjunct is the operator's choice,
or no live case wants another contending version of its key, whatever the validity of that
case's runs. -/
theorem uncontested_safe (s : State) (live : List Nat) (keyOf : Nat → Nat) (alive : Nat → Bool)
    (res : Conflict.Resolution) (e : Nat) (h : uncontested s live keyOf alive res e = true) :
    res (keyOf e) = some e ∨
      (res (keyOf e) = none ∧
        ∀ c ∈ live, ∀ e2 ∈ wants keyOf (keyOf e) (caseRuns s c), alive e2 = true → e2 = e) := by
  rcases Conflict.fixed_hold_safe _ res e (keyOf e) h with h1 | ⟨h1, h2⟩
  · exact Or.inl h1
  · refine Or.inr ⟨h1, fun c hc e2 he2 ha => ?_⟩
    have hm : ({ owner := c, eff := e2, key := keyOf e, ready := 0,
                 valid := stands (caseRuns s c) e2 } : Conflict.Decl) ∈
        pool s live keyOf alive (keyOf e) := by
      simp only [pool, List.mem_flatMap, List.mem_map, List.mem_filter]
      exact ⟨c, hc, e2, ⟨he2, ha⟩, rfl⟩
    exact h2 _ hm rfl

/-- The hold of an effect between two attempts carries no rule. An effect that passes the
conflict conjunct while a live case wants another idle version of its key is the operator's
choice, and that choice is a conflict for the other version. So no effect takes a key from an
idle effect that is still admissible. -/
theorem key_not_taken_from_wanted (s : State) (live : List Nat) (keyOf : Nat → Nat)
    (alive : Nat → Bool) (res : Conflict.Resolution) (e g c : Nat)
    (h : uncontested s live keyOf alive res e = true) (hc : c ∈ live)
    (hg : g ∈ wants keyOf (keyOf e) (caseRuns s c)) (ha : alive g = true) (hne : g ≠ e) :
    res (keyOf e) = some e := by
  rcases uncontested_safe s live keyOf alive res e h with h1 | ⟨_, h2⟩
  · exact h1
  · exact absurd (h2 c hc g hg ha) hne

/-! ## The key is a lock (K5) -/

/-- The state of an effect in the outbox. An `idle` effect has no request outstanding and every
request sent for it was refused: it has no row, or its newest row is `retryable`. -/
inductive Outbox where
  | idle | attempting | confirmed | failed | unknown
  deriving DecidableEq, Repr

def Outbox.isIdle : Outbox → Bool
  | .idle => true
  | _ => false

/-- A `failed` or an `unknown` effect has given up: it may yield its key to a reissue. -/
def Outbox.gaveUp : Outbox → Bool
  | .failed | .unknown => true
  | _ => false

/-- An effect is compensated when the outbox has its undo confirmed. No row of the effect
itself says so. -/
def compensated (st : Nat → Outbox) (undoOf : Nat → Option Nat) (e : Nat) : Bool :=
  match undoOf e with
  | some u => st u == .confirmed
  | none => false

/-- `f` yields its key to `e`. A `failed` or an `unknown` effect yields to `e` when `e` is
declared as its reissue and a valid run declares `e`. For an `unknown` effect that declaration
is the operator's choice. A `failed` effect also yields to `e` when an operator's resolution of
the key names `e` (`chosen e`). An `unknown` effect yields to no resolution. -/
def yields (st : Nat → Outbox) (reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool)
    (f e : Nat) : Bool :=
  ((st f).gaveUp && reissueOf e == some f && valid e) || (st f == .failed && chosen e)

/-- `key_holders`, as `e` reads it: `f` holds the key against `e` while it is not idle. A
`retryable` row gives the key back, and so does the `confirmed` row of the undo of `f`. An
effect that gave up yields it by `yields`. -/
def blocks (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool)
    (f e : Nat) : Bool :=
  !(st f).isIdle && !compensated st undoOf f && !yields st reissueOf valid chosen f e

/-- `admissible`: wanted, idle, and no effect of `es` holds its key against it. `wanted` is the
ownership and conflict conjuncts, or `UndoAdmissible` for an undo. -/
def admissible (wanted : Nat → Bool) (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid chosen : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat) (e : Nat) : Bool :=
  wanted e && (st e).isIdle &&
    es.all fun f => !(keyOf f == keyOf e && blocks st undoOf reissueOf valid chosen f e)

/-- An effect with no declared undo is never compensated. -/
theorem no_undo_not_compensated (st : Nat → Outbox) (undoOf : Nat → Option Nat) (e : Nat)
    (h : undoOf e = none) : compensated st undoOf e = false := by
  simp [compensated, h]

/-- An effect is compensated exactly when its undo is confirmed: the two are one row. -/
theorem compensated_iff (st : Nat → Outbox) (undoOf : Nat → Option Nat) (e u : Nat)
    (h : undoOf e = some u) : compensated st undoOf e = true ↔ st u = .confirmed := by
  simp [compensated, h]

/-- A compensated effect holds its key against no effect. -/
theorem compensated_frees_key (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid chosen : Nat → Bool) (f e : Nat) (h : compensated st undoOf f = true) :
    blocks st undoOf reissueOf valid chosen f e = false := by
  simp [blocks, h]

/-- An effect that is not idle is never admissible, whether or not it still
holds its key. A failed or an unknown effect that gave its key away stays as it is. -/
theorem final_never_admissible (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (e : Nat) (h : (st e).isIdle = false) :
    admissible wanted st undoOf reissueOf valid chosen keyOf es e = false := by
  simp [admissible, h]

/-- One holder per key: an effect is admissible only when no effect holds its key against it. -/
theorem admissible_key_free (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (e : Nat) (h : admissible wanted st undoOf reissueOf valid chosen keyOf es e = true)
    (f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) :
    blocks st undoOf reissueOf valid chosen f e = false := by
  simp only [admissible, Bool.and_eq_true, List.all_eq_true] at h
  have := h.2 f hf
  simpa [hk] using this

/-- No effect of `es` on the key of `e` blocks `e` when `e` is admissible, so an effect that
does block makes `e` not admissible. -/
theorem blocked_not_admissible (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e)
    (hb : blocks st undoOf reissueOf valid chosen f e = true) :
    admissible wanted st undoOf reissueOf valid chosen keyOf es e = false := by
  cases h : admissible wanted st undoOf reissueOf valid chosen keyOf es e with
  | false => rfl
  | true =>
    have := admissible_key_free wanted st undoOf reissueOf valid chosen keyOf es e h f hf hk
    rw [hb] at this
    cases this

/-- An effect that gave up holds its key against everything but its validly declared reissue
and, for a `failed` effect, the version an operator's resolution names. -/
theorem gave_up_blocks (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid chosen : Nat → Bool) (f e : Nat) (h : (st f).gaveUp = true)
    (hc : compensated st undoOf f = false) :
    blocks st undoOf reissueOf valid chosen f e =
      !((reissueOf e == some f && valid e) || (st f == .failed && chosen e)) := by
  unfold blocks yields
  cases hst : st f <;> simp [hst, Outbox.gaveUp, Outbox.isIdle, hc] at h ⊢

/-- A reissue releases the key to the reissue alone. An effect that is not the reissue of `f`
is never admissible while `f` is not idle and not compensated, whatever reissue of `f` is
declared, unless `f` is `failed` and an operator's resolution names the effect. -/
theorem not_reissue_blocked (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (ho : (st f).isIdle = false)
    (hc : compensated st undoOf f = false) (hr : reissueOf e ≠ some f)
    (hx : st f ≠ .failed ∨ chosen e = false) :
    admissible wanted st undoOf reissueOf valid chosen keyOf es e = false := by
  refine blocked_not_admissible wanted st undoOf reissueOf valid chosen keyOf es e f hf hk ?_
  rcases hx with hx | hx
  · simp [blocks, yields, ho, hc, hr, hx]
  · simp [blocks, yields, ho, hc, hr, hx]

/-- Without a valid declaration of its reissue, and without a resolution that names the
effect that asks, an effect that gave up keeps its key. -/
theorem gave_up_keeps_key (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (hg : (st f).gaveUp = true)
    (hc : compensated st undoOf f = false) (hv : valid e = false) (hch : chosen e = false) :
    admissible wanted st undoOf reissueOf valid chosen keyOf es e = false := by
  refine blocked_not_admissible wanted st undoOf reissueOf valid chosen keyOf es e f hf hk ?_
  rw [gave_up_blocks st undoOf reissueOf valid chosen f e hg hc]
  simp [hv, hch]

/-- A `failed` effect keeps its key. While `f` is `failed`, no effect of its key is admissible
unless it is declared as the reissue of `f` or an operator's resolution names it, whatever
any case wants. -/
theorem failed_keeps_key (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (hs : st f = .failed)
    (hc : compensated st undoOf f = false) (hr : reissueOf e ≠ some f) (hch : chosen e = false) :
    admissible wanted st undoOf reissueOf valid chosen keyOf es e = false :=
  not_reissue_blocked wanted st undoOf reissueOf valid chosen keyOf es e f hf hk
    (by simp [hs, Outbox.isIdle]) hc hr (Or.inr hch)

/-- An `unknown` effect keeps its key against every effect but its reissue, whatever an
operator resolved: the exemption of a resolution is for a `failed` effect only. -/
theorem unknown_keeps_key (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (hs : st f = .unknown)
    (hc : compensated st undoOf f = false) (hr : reissueOf e ≠ some f) :
    admissible wanted st undoOf reissueOf valid chosen keyOf es e = false :=
  not_reissue_blocked wanted st undoOf reissueOf valid chosen keyOf es e f hf hk
    (by simp [hs, Outbox.isIdle]) hc hr (Or.inl (by simp [hs]))

/-- A `failed` effect does not hold its key against the version an operator's resolution
names. The failed effect did not write, so the key has no write to protect. -/
theorem failed_yields_to_chosen (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid chosen : Nat → Bool) (f e : Nat) (hs : st f = .failed) (hch : chosen e = true) :
    blocks st undoOf reissueOf valid chosen f e = false := by
  simp [blocks, yields, hs, hch]

/-- An effect is admissible when it is wanted and idle, and every other effect of its key is
idle, compensated, the effect it reissues, which gave up, or a `failed` effect while an
operator's resolution names this one. -/
theorem reissue_admissible (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (r : Nat) (ha : wanted r = true) (hv : valid r = true)
    (ho : (st r).isIdle = true)
    (hfree : ∀ f ∈ es, keyOf f = keyOf r →
      (st f).isIdle = true ∨ compensated st undoOf f = true ∨
        ((st f).gaveUp = true ∧ reissueOf r = some f) ∨ (st f = .failed ∧ chosen r = true)) :
    admissible wanted st undoOf reissueOf valid chosen keyOf es r = true := by
  simp only [admissible, ha, ho, Bool.true_and, List.all_eq_true]
  intro f hf
  by_cases hk : keyOf f = keyOf r
  · rcases hfree f hf hk with h | h | ⟨h, hr⟩ | ⟨h, hch⟩
    · simp [blocks, h]
    · simp [blocks, h]
    · simp [blocks, yields, h, hr, hv]
    · simp [blocks, yields, h, hch]
  · simp [hk]

/-! ## The lifecycle: two steps (K5.1, K5.2) -/

/-- The attempt step: the state after the handler acts on an effect with no request of this
process outstanding. `adm` is what it read for `admissible`. `window` is whether the window of
the effect is open. An idle effect gets its `attempting` row when admissible. An `attempting`
effect is uncertain: it stays `attempting` and is sent again inside its window, and ends
`unknown` outside. Every other state is final for this step. -/
def attempt (adm window : Bool) : Outbox → Outbox
  | .idle => if adm then .attempting else .idle
  | .attempting => if window then .attempting else .unknown
  | s => s

/-- What the action body answered. `unknown` says that the request may have written: the body
raised `OutcomeUnknownError` or an exception it did not classify. A lost answer writes no
row. -/
inductive Answer where
  | ok | retryable | permanent | unknown

/-- An answer is a refusal when it says that its request did not write. -/
def Answer.refusal : Answer → Bool
  | .retryable | .permanent => true
  | _ => false

/-- The send step: the state after an answered request. `dirty`: an earlier request of the
effect has no clean answer. `left`: the attempt count is below `max_attempts`. -/
def answer (dirty left : Bool) : Answer → Outbox
  | .ok => .confirmed
  | .retryable =>
    if left then (if dirty then .attempting else .idle)
    else (if dirty then .unknown else .failed)
  | .permanent => if dirty then .unknown else .failed
  | .unknown => if left then .attempting else .unknown

/-- No `attempting` row is written for an idle effect unless it is admissible. The first
request and every retry are this one case. -/
theorem attempt_needs_admissible (adm window : Bool) (h : attempt adm window .idle = .attempting) :
    adm = true := by
  cases adm
  · simp [attempt] at h
  · rfl

/-- An idle effect that is not admissible stays idle: it holds no key and may be attempted
once it is admissible again. -/
theorem stale_attempt_stays_idle (adm window : Bool) (h : adm = false) :
    (attempt adm window .idle).isIdle = true := by
  simp [attempt, h, Outbox.isIdle]

/-- An uncertain effect is never idle again and never `failed` by the attempt step: it is
sent again inside its window and ends `unknown` outside, whatever `admissible` says. -/
theorem uncertain_needs_window (adm window : Bool) :
    attempt adm window .attempting = if window then .attempting else .unknown := rfl

/-- The attempt step changes no final state and no compensated effect. -/
theorem attempt_keeps_final (adm window : Bool) (s : Outbox) (h : s ≠ .idle) (h' : s ≠ .attempting) :
    attempt adm window s = s := by
  cases s <;> simp [attempt] at h h' ⊢

/-- `unknown` is honest: an answered request ends an effect `unknown` only when an earlier
request has no clean answer, or when its own answer is `unknown`. -/
theorem unknown_needs_dirty (dirty left : Bool) (a : Answer) (h : answer dirty left a = .unknown) :
    dirty = true ∨ a = .unknown := by
  cases dirty
  · cases a <;> cases left <;> simp [answer] at h ⊢
  · exact Or.inl rfl

/-- A refusal ends an effect `unknown` only when an earlier request has no clean answer. -/
theorem refusal_unknown_needs_dirty (dirty left : Bool) (a : Answer) (hr : a.refusal = true)
    (h : answer dirty left a = .unknown) : dirty = true := by
  cases dirty
  · cases a <;> cases left <;> simp [answer, Answer.refusal] at h hr
  · rfl

/-- An `unknown` answer is not a refusal: it never writes `failed`, never makes the effect
idle and never confirms it, whatever came before. -/
theorem unknown_answer_keeps_doubt (dirty left : Bool) :
    answer dirty left .unknown ≠ .failed ∧ answer dirty left .unknown ≠ .idle ∧
      answer dirty left .unknown ≠ .confirmed := by
  cases left <;> simp [answer]

/-- An `unknown` answer counts: with no attempt left it ends the effect `unknown`, and with
one left the effect stays `attempting`, which the attempt step reads as uncertain. -/
theorem unknown_answer_is_counted (dirty left : Bool) :
    answer dirty left .unknown = if left then .attempting else .unknown := rfl

/-- An effect ends `failed` only on a refusal with every earlier request cleanly answered. -/
theorem failed_needs_clean_refusal (dirty left : Bool) (a : Answer)
    (h : answer dirty left a = .failed) : dirty = false ∧ a.refusal = true := by
  cases dirty <;> cases a <;> cases left <;> simp [answer, Answer.refusal] at h ⊢

/-- A refusal says nothing about an earlier request with no answer. After one, no refusal
writes `failed` and none makes the effect idle. -/
theorem dirty_never_failed_nor_idle (left : Bool) (a : Answer) :
    answer true left a ≠ .failed ∧ answer true left a ≠ .idle := by
  cases a <;> cases left <;> simp [answer]

/-- A `retryable` refusal with an attempt left never ends an effect: it puts it back where
it was before the request. -/
theorem retryable_is_retried (dirty : Bool) :
    answer dirty true .retryable = if dirty then .attempting else .idle := by
  cases dirty <;> rfl

/-! ## An undo is an effect (K6) -/

/-- The `admissible` of an undo is `UndoAdmissible`, at every attempt step. So no
`attempting` row is written for an idle undo, first request or retry, while a case that asked
for its target, at any depth, and still exists is undecided. -/
theorem undo_retry_waits (d : Declared) (s : State) (os : List Undo.Orphan)
    (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (ha : Asker d o.id c) (hl : Cases s c)
    (hu : ¬ Decided s c) (adm window : Bool) (hadm : adm = true → UndoAdmissible d s os o) :
    attempt adm window .idle = .idle := by
  cases adm
  · rfl
  · exact absurd (hadm rfl) (no_undo_while_asker_undecided d s os o c hc ha hl hu)

/-- No `attempting` row is written for an idle undo while an orphan one case declared with
its target is in flight or was confirmed later. -/
theorem undo_retry_newest_first (d : Declared) (s : State) (os : List Undo.Orphan)
    (o n : Undo.Orphan) (hn : n ∈ os) (hne : n.id ≠ o.id) (hu : n.hasUndo = true)
    (hr : Undo.relTable (effectRows d) n.id o.id = true) (hl : n.confirmed = false ∨ n.later o = true)
    (adm window : Bool) (hadm : adm = true → UndoAdmissible d s os o) :
    attempt adm window .idle = .idle := by
  cases adm
  · rfl
  · exact absurd (hadm rfl) (undo_newest_first d s os o n hn hne hu hr hl)

/-! ## The undo a case asks for (K6, DD26) -/

/-- Case `c` asks for undo `u`: it stands, and its latest run names `u`. -/
def Asks (s : State) (u c : Nat) : Prop := Stands s c ∧ newest (world s) c (·.names u) = true

/-- The cases the undo `u` of effect `e` waits for when its owners ask for it: a case that
declared `e` and does not ask, and every case with a child row for one that does not ask
either. -/
inductive Waited (d : Declared) (s : State) (u e : Nat) : Nat → Prop
  | direct {c : Nat} : .effect e c ∈ d → ¬ Asks s u c → Waited d s u e c
  | parent {p c : Nat} : .child p c ∈ d → ¬ Asks s u p → Waited d s u e c → Waited d s u e p

/-- The undo `u` of the confirmed effect `o` may be admitted at the request of its owners:
some case asks for it, every case that exists and owns `o` asks for it, and every other asker
that exists is decided. The order is in the reads of `ctx.undo()` (`undoStep`). -/
def AskedUndo (d : Declared) (s : State) (u : Nat) (_os : List Undo.Orphan) (o : Undo.Orphan) :
    Prop :=
  o.confirmed = true ∧ (∃ c ∈ s.ids, Asks s u c) ∧
    (∀ c ∈ s.ids, Cases s c → owned s c o.id = true → Asks s u c) ∧
    (∀ c ∈ s.ids, Waited d s u o.id c → Cases s c → Decided s c)

/-- K4 for an asked undo: some settled case names the undo in its latest run, and that run
did not fail and is not rolled back. -/
theorem asked_undo_needs_standing_asker (d : Declared) (s : State) (u : Nat)
    (os : List Undo.Orphan) (o : Undo.Orphan) (h : AskedUndo d s u os o) :
    ∃ c ∈ s.ids, Settled s c ∧ ∃ n rest, caseRuns s c = n :: rest ∧
      n.status ≠ .failed ∧ n.rolledBack = false ∧ n.names u = true := by
  obtain ⟨c, hc, ⟨hs, hn⟩, hu⟩ := h.2.1
  refine ⟨c, hc, hs, ?_⟩
  unfold newest at hn hu
  simp only [world] at hn hu
  cases hr : caseRuns s c with
  | nil => simp [hr] at hn
  | cons n rest =>
    simp [hr] at hn hu
    exact ⟨n, rest, rfl, hn.1, hn.2, hu⟩

/-- No undo is admitted at the request of one owner while another case that exists owns the
target and does not ask for the undo. -/
theorem no_asked_undo_while_other_owns (d : Declared) (s : State) (u : Nat)
    (os : List Undo.Orphan) (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (hl : Cases s c)
    (ho : owned s c o.id = true) (hn : ¬ Asks s u c) : ¬ AskedUndo d s u os o :=
  fun h => hn (h.2.2.1 c hc hl ho)

/-- A case whose latest run is rolled back or failed does not ask: an undo is not admitted
on the word of a run that no longer stands. -/
theorem rolled_back_does_not_ask (s : State) (u c : Nat)
    (h : newest (world s) c (fun n => n.status != .failed && !n.rolledBack) = false) :
    ¬ Asks s u c := by
  intro ha
  rw [ha.1.2] at h
  cases h

/-- The wait of an asked undo: no undo while a case that asked for the target, does not ask
for the undo and still exists is undecided. -/
theorem no_asked_undo_while_other_asker_undecided (d : Declared) (s : State) (u : Nat)
    (os : List Undo.Orphan) (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids)
    (hw : Waited d s u o.id c) (hl : Cases s c) (hu : ¬ Decided s c) : ¬ AskedUndo d s u os o :=
  fun h => hu (h.2.2.2 c hc hw hl)

/-- A case that asks for the undo is not waited for, whatever it declared. A pending run that
awaits its own undo does not hold that undo back. -/
theorem asker_not_waited (d : Declared) (s : State) (u e c : Nat) (ha : Asks s u c) :
    ¬ Waited d s u e c := by
  intro h
  cases h with
  | direct _ hn => exact hn ha
  | parent _ hn _ => exact hn ha

/-- The wait of an asked undo is a part of the wait of an orphan's undo. -/
theorem waited_is_asker (d : Declared) (s : State) (u e c : Nat) (h : Waited d s u e c) :
    Asker d e c := by
  induction h with
  | direct hd _ => exact Asker.direct hd
  | parent hk _ _ ih => exact Asker.parent hk ih

/-- When every case that declared the target asks for the undo, the undo waits for no case:
not for a declarer, and not for a parent of one, pending or not. -/
theorem all_declarers_ask_no_wait (d : Declared) (s : State) (u e : Nat)
    (hall : ∀ c, .effect e c ∈ d → Asks s u c) (c : Nat) : ¬ Waited d s u e c := by
  intro h
  induction h with
  | direct hd hn => exact hn (hall _ hd)
  | parent _ _ _ ih => exact ih

/-- An orphan has no owner among the cases that exist, so the two arms of the undo rule
never hold for one target on the word of one owner. -/
theorem orphan_has_no_owner (s : State) (e c : Nat) (h : Orphaned s e) (hc : c ∈ s.ids)
    (hl : Cases s c) : owned s c e = false :=
  h.1.2 c hc hl

/-- The `admissible` of an undo is one of the two arms, at every attempt step. So no
`attempting` row is written for an idle undo, first request or retry, while a case that
exists owns its target and does not ask for the undo. -/
theorem undo_of_owned_needs_every_owner (d : Declared) (s : State) (u : Nat)
    (os : List Undo.Orphan) (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (hl : Cases s c)
    (ho : owned s c o.id = true) (hn : ¬ Asks s u c) (adm window : Bool)
    (hadm : adm = true → UndoAdmissible d s os o ∨ AskedUndo d s u os o) :
    attempt adm window .idle = .idle := by
  cases adm
  · rfl
  · cases hadm rfl with
    | inl h => rw [orphan_has_no_owner s o.id c h.1 hc hl] at ho; cases ho
    | inr h => exact absurd h (no_asked_undo_while_other_owns d s u os o c hc hl ho hn)

/-! ## The operator's decision on an `unknown` effect (H9, DD28) -/

/-- What an operator decides for an `unknown` effect. -/
inductive Choice where
  | reissue | done | abandon
  deriving DecidableEq

/-- The `on_unknown` argument of `ctx.act`. -/
inductive OnUnknown where
  | wait | raise
  deriving DecidableEq

/-- What `ctx.act` does when it sees the effect it awaits `unknown`. `wait`: the run ends
pending. `reissue`: it declares the reissue and awaits it. `proceed`: it returns the result the
operator recorded. `fail`: it raises `EffectAbandonedError`. `raise`: it raises
`EffectUnknownError`. -/
inductive Step where
  | wait | reissue | proceed | fail | raise
  deriving DecidableEq

/-- `ctx.act` on an `unknown` effect. With `raise` it reads no decision. With `wait` it reads
the decision key and applies what it finds. -/
def onUnknown : OnUnknown → Option Choice → Step
  | .raise, _ => .raise
  | .wait, none => .wait
  | .wait, some .reissue => .reissue
  | .wait, some .done => .proceed
  | .wait, some .abandon => .fail

/-- H9 by construction: `ctx.act` declares the reissue of an `unknown` effect only in the
`wait` mode and only when the decision it read is `reissue`. -/
theorem reissue_needs_decision (m : OnUnknown) (d : Option Choice) (h : onUnknown m d = .reissue) :
    m = .wait ∧ d = some .reissue := by
  cases m with
  | raise => cases h
  | wait =>
    cases d with
    | none => cases h
    | some c => cases c <;> first | exact ⟨rfl, rfl⟩ | cases h

/-- In the `wait` mode the call waits exactly when there is no decision. -/
theorem undecided_waits (d : Option Choice) : onUnknown .wait d = .wait ↔ d = none := by
  cases d with
  | none => simp [onUnknown]
  | some c => cases c <;> simp [onUnknown]

/-- In the `raise` mode the call raises whatever the decision is: it neither waits nor
reissues. -/
theorem raise_reads_no_decision (d : Option Choice) : onUnknown .raise d = .raise := by
  cases d <;> rfl

/-- The error a body may pass as `reissue=`. -/
inductive EffectError where
  | failed | undone | abandoned | unknown
  deriving DecidableEq

/-- `reissue=` accepts the error of a `failed` effect and of a `compensated` one. It refuses
the two errors of an `unknown` effect with `UsageError`. -/
def reissueArg : EffectError → Bool
  | .failed | .undone => true
  | .abandoned | .unknown => false

/-- No body reissues an `unknown` effect through `reissue=`: not with the error of the
`raise` mode, and not with the error of the decision `abandon`, which is an
`EffectFailedError` by its type. -/
theorem reissue_arg_not_unknown (e : EffectError) (h : reissueArg e = true) :
    e ≠ .unknown ∧ e ≠ .abandoned := by
  cases e <;> simp [reissueArg] at h ⊢

/-! ## What an action body answers (H5, DD27) -/

/-- How an action body ended without returning: with one of the SDK's three error types, or
with another exception of type `t`. -/
inductive Raised (T : Type) where
  | retryableError | permanentError | outcomeUnknown
  | other (t : T)

/-- The answer of a body that raised. `retryable` and `permanent` are the lists of the
`@action` decorator. A type in neither is `unknown`. -/
def classify {T : Type} (retryable permanent : T → Bool) : Raised T → Answer
  | .retryableError => .retryable
  | .permanentError => .permanent
  | .outcomeUnknown => .unknown
  | .other t => if permanent t then .permanent else if retryable t then .retryable else .unknown

/-- An exception the author listed nowhere is the answer `unknown`. -/
theorem unlisted_is_unknown {T : Type} (retryable permanent : T → Bool) (t : T)
    (hr : retryable t = false) (hp : permanent t = false) :
    classify retryable permanent (.other t) = .unknown := by
  simp [classify, hr, hp]

/-- A refusal is the author's word: an exception is answered as a refusal only when it is one
of the SDK's two refusal types or its type is in one of the two lists. -/
theorem refusal_is_promised {T : Type} (retryable permanent : T → Bool) (t : T)
    (h : (classify retryable permanent (.other t)).refusal = true) :
    retryable t = true ∨ permanent t = true := by
  cases hp : permanent t
  · cases hr : retryable t
    · simp [classify, hp, hr, Answer.refusal] at h
    · exact Or.inl rfl
  · exact Or.inr rfl

/-- A type in `retryable=` is a `retryable` refusal with every rule of one. With every earlier
request cleanly answered it makes the effect idle while an attempt is left, and ends it
`failed` when none is. -/
theorem listed_retryable_counts {T : Type} (retryable permanent : T → Bool) (t : T)
    (hr : retryable t = true) (hp : permanent t = false) (left : Bool) :
    answer false left (classify retryable permanent (.other t)) = if left then .idle else .failed := by
  cases left <;> simp [classify, hr, hp, answer]

/-! ## `ctx.undo()` and the effects in flight (DD29) -/

/-- An effect a case owns, as `ctx.undo()` reads it. `named`: the calling run names it.
`decided`: an operator's decision exists for it. -/
structure Held where
  state : Outbox
  named : Bool
  decided : Bool

/-- `ctx.undo()` waits for an effect that is `attempting`, for an idle effect the calling run
names, and for an `unknown` effect with no decision. -/
def Held.inFlight (o : Held) : Bool :=
  match o.state with
  | .attempting => true
  | .idle => o.named
  | .unknown => !o.decided
  | _ => false

/-- One run of `ctx.undo()`: wait, declare the undo of the newest undoable effect, or
return. -/
inductive UndoStep where
  | wait | undo (e : Nat) | done
  deriving DecidableEq

def undoStep (owned : List Held) (undoable : List Nat) : UndoStep :=
  if owned.any Held.inFlight then .wait
  else match undoable with
    | [] => .done
    | e :: _ => .undo e

/-- When `ctx.undo()` returns, nothing the case owns is in flight and nothing is left to undo:
no effect is `attempting`, no effect the run names is idle, no `unknown` effect is without a
decision, and the list of confirmed effects with an undo is empty. -/
theorem undo_returns_clean (owned : List Held) (undoable : List Nat)
    (h : undoStep owned undoable = .done) :
    undoable = [] ∧ ∀ o ∈ owned, o.state ≠ .attempting ∧ (o.state = .idle → o.named = false) ∧
      (o.state = .unknown → o.decided = true) := by
  unfold undoStep at h
  split at h
  · cases h
  · rename_i hw
    refine ⟨?_, fun o ho => ?_⟩
    · cases undoable with
      | nil => rfl
      | cons e t => cases h
    · have hf : o.inFlight = false := by
        cases hx : o.inFlight
        · rfl
        · exact absurd (List.any_eq_true.mpr ⟨o, ho, hx⟩) hw
      unfold Held.inFlight at hf
      cases hs : o.state <;> simp [hs] at hf ⊢ <;> exact hf

/-- Newest first for an asked undo: the undo `ctx.undo()` declares is of the first entry of
`undoable:`, the newest confirmed, and it declares it only with nothing in flight. -/
theorem asked_undo_newest_first (owned : List Held) (undoable : List Nat) (e : Nat)
    (h : undoStep owned undoable = .undo e) :
    undoable.head? = some e ∧ ∀ o ∈ owned, o.inFlight = false := by
  unfold undoStep at h
  split at h
  · cases h
  · rename_i hw
    refine ⟨?_, fun o ho => ?_⟩
    · cases undoable with
      | nil => cases h
      | cons a t => cases h; rfl
    · cases hx : o.inFlight
      · rfl
      · exact absurd (List.any_eq_true.mpr ⟨o, ho, hx⟩) hw

/-- `ctx.undo()` declares no undo while an effect of its case is in flight. -/
theorem undo_waits_for_flight (owned : List Held) (undoable : List Nat) (o : Held)
    (ho : o ∈ owned) (hf : o.inFlight = true) : undoStep owned undoable = .wait := by
  have : owned.any Held.inFlight = true := List.any_eq_true.mpr ⟨o, ho, hf⟩
  simp [undoStep, this]

/-- An idle effect that only an earlier owning run named is not waited for: it is held, and
no request starts for it on the word of this run. A final state is not waited for either. -/
theorem held_idle_not_in_flight (o : Held) (hs : o.state = .idle) (hn : o.named = false) :
    o.inFlight = false := by
  simp [Held.inFlight, hs, hn]

/-! ## The next issue of an effect the engine compensated (DD30) -/

/-- An issue is released to a case when it is `confirmed`, its undo is confirmed, and the case
has no row in `declared` for that undo (`asked e = false`): the engine undid it, for an orphan
or by an update, not the case. -/
def released (st : Nat → Outbox) (undoOf : Nat → Option Nat) (asked : Nat → Bool) (e : Nat) : Bool :=
  st e == .confirmed && compensated st undoOf e && !asked e

/-- The key `issue:`: how many issues of `chain`, from its first, are released to the case.
A declaration of the first effect of `chain` declares the issue at that index. -/
def issue (rel : Nat → Bool) : List Nat → Nat
  | [] => 0
  | e :: rest => if rel e then issue rel rest + 1 else 0

/-! ## Commit obligations (DD37) -/

/-- `g`, another effect recorded for the obligation of the commit `e`, holds the obligation
against it: it is `attempting` or `confirmed`, or `unknown` unless `e` is the reissue of `g` an
operator chose (`decided g`). A `failed` effect did not write and holds nothing. -/
def oblHolds (st : Nat → Outbox) (reissueOf : Nat → Option Nat) (decided : Nat → Bool) (g e : Nat) :
    Bool :=
  g != e && (st g == .attempting || st g == .confirmed ||
    (st g == .unknown && !(reissueOf e == some g && decided g)))

/-- The gate condition of an obligation: a commit `e` the gate otherwise admits (`adm`) is
admitted only while no effect `recorded` for its obligation holds the obligation against it. -/
def commitAdmissible (adm : Bool) (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (decided : Nat → Bool) (recorded : List Nat) (e : Nat) : Bool :=
  adm && recorded.all fun g => !oblHolds st reissueOf decided g e

/-- An effect admissible in commit mode has no other effect of its obligation that is
`attempting` or `confirmed`, and none that is `unknown` unless the effect is its operator-chosen
reissue. -/
theorem commit_admissible_obligation_free (adm : Bool) (st : Nat → Outbox)
    (reissueOf : Nat → Option Nat) (decided : Nat → Bool) (recorded : List Nat) (e : Nat)
    (h : commitAdmissible adm st reissueOf decided recorded e = true) (g : Nat) (hg : g ∈ recorded)
    (hne : g ≠ e) :
    st g ≠ .attempting ∧ st g ≠ .confirmed ∧
      (st g = .unknown → reissueOf e = some g ∧ decided g = true) := by
  simp only [commitAdmissible, Bool.and_eq_true, List.all_eq_true] at h
  have hx := h.2 g hg
  have hne' : (g != e) = true := by simp [hne]
  refine ⟨fun ha => ?_, fun hc => ?_, fun hu => ?_⟩
  · simp [oblHolds, hne', ha] at hx
  · simp [oblHolds, hne', hc] at hx
  · simp [oblHolds, hne', hu] at hx
    exact ⟨hx.1, hx.2⟩

/-- A `failed` effect of the obligation never holds it: the reissue of a failed commit is not
held by it. -/
theorem failed_holds_no_obligation (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (decided : Nat → Bool) (g e : Nat) (hs : st g = .failed) :
    oblHolds st reissueOf decided g e = false := by
  simp [oblHolds, hs]

/-- What a `ctx.commit` declares: the effect the key `obligation:` records for its issue, else
the effect it converts, else the obligation's own effect for the issue (`own issue`). The
inputs are the key, the issue and what the case maintains, and nothing of the case or stay. -/
def resolveCommit (entries : List (Nat × Nat)) (convert : Option Nat) (own : Nat → Nat)
    (issue : Nat) : Nat :=
  match entries.find? (·.1 == issue) with
  | some (_, eff) => eff
  | none => convert.getD (own issue)

/-- A commit of an obligation that has an entry for its issue declares that entry, in every stay
and every case of its scope, whatever the case maintains: a returning row, or another case of a
`"key"` obligation, declares the effect already recorded and sends nothing more. -/
theorem commit_resolves_across_stays (entries : List (Nat × Nat)) (c₁ c₂ : Option Nat)
    (own : Nat → Nat) (issue eff : Nat) (h : entries.find? (·.1 == issue) = some (issue, eff)) :
    resolveCommit entries c₁ own issue = eff ∧ resolveCommit entries c₂ own issue = eff := by
  simp [resolveCommit, h]

/-- The issue a declaration without `reissue=` gets: a maintained one reads the key `issue:`, and
a commit reads none of the engine's undos. -/
def declIssue (commit : Bool) (rel : Nat → Bool) (chain : List Nat) : Nat :=
  if commit then 0 else issue rel chain

/-- A commit is never redone by the engine: a commit declares its first issue unless it passes
`reissue=`, whatever the engine did to its effects. -/
theorem commit_not_redone (rel : Nat → Bool) (chain : List Nat) : declIssue true rel chain = 0 := rfl

/-- `ctx.commit` takes as `reissue=` the error of a `failed` effect, and nothing else: a commit is
never compensated, and an `unknown` or abandoned one may have written. -/
def commitReissueArg : EffectError → Bool
  | .failed => true
  | .undone | .abandoned | .unknown => false

/-- Only the error of a `failed` effect reissues a commit. -/
theorem commit_reissue_arg_failed_only (e : EffectError) (h : commitReissueArg e = true) :
    e = .failed := by
  cases e <;> simp [commitReissueArg] at h ⊢

/-- A `failed` commit did not write, and may be reissued (E6): `ctx.commit` accepts its error as
`reissue=`, and the reissue a valid run declares is admissible against it, since the `failed`
effect yields its key to its reissue. Every other effect of the key must be idle or compensated,
as for any admission. -/
theorem failed_commit_reissue (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (keyOf : Nat → Nat)
    (es : List Nat) (f r : Nat) (hs : st f = .failed) (hr : reissueOf r = some f)
    (hw : wanted r = true) (hv : valid r = true) (ho : (st r).isIdle = true)
    (hfree : ∀ g ∈ es, g ≠ f → keyOf g = keyOf r →
      (st g).isIdle = true ∨ compensated st undoOf g = true) :
    commitReissueArg .failed = true ∧
      admissible wanted st undoOf reissueOf valid chosen keyOf es r = true := by
  refine ⟨rfl, reissue_admissible wanted st undoOf reissueOf valid chosen keyOf es r hw hv ho ?_⟩
  intro g hg hk
  by_cases hgf : g = f
  · subst hgf
    exact Or.inr (Or.inr (Or.inl ⟨by simp [hs, Outbox.gaveUp], hr⟩))
  · rcases hfree g hg hgf hk with h | h
    · exact Or.inl h
    · exact Or.inr (Or.inl h)

/-- A declaration moves to the next issue only past a compensated effect, and only in a case
that did not declare the undo. -/
theorem issue_after_undo (st : Nat → Outbox) (undoOf : Nat → Option Nat) (asked : Nat → Bool)
    (e : Nat) (rest : List Nat) (h : 0 < issue (released st undoOf asked) (e :: rest)) :
    compensated st undoOf e = true ∧ st e = .confirmed ∧ asked e = false := by
  unfold issue at h
  split at h
  · rename_i hr
    simp only [released, Bool.and_eq_true] at hr
    exact ⟨hr.1.2, by simpa using hr.1.1, by simpa using hr.2⟩
  · cases h

/-- A case that declared the undo of an effect keeps declaring that effect: what a saga
undid is not sent again by the line that declared it. -/
theorem own_undo_keeps_issue (st : Nat → Outbox) (undoOf : Nat → Option Nat)
    (asked : Nat → Bool) (e : Nat) (rest : List Nat) (h : asked e = true) :
    issue (released st undoOf asked) (e :: rest) = 0 := by
  simp [issue, released, h]

/-- A maintained effect the engine compensated is released, with no flag of its action. -/
theorem engine_undo_released (st : Nat → Outbox) (undoOf : Nat → Option Nat) (asked : Nat → Bool)
    (e : Nat) (hs : st e = .confirmed) (hc : compensated st undoOf e = true) (ha : asked e = false) :
    released st undoOf asked e = true := by
  simp [released, hs, hc, ha]

/-- A `failed` or an `unknown` effect has no next issue by this rule. The first keeps
`reissue=`, the second the operator's decision. -/
theorem gave_up_no_issue (st : Nat → Outbox) (undoOf : Nat → Option Nat) (asked : Nat → Bool)
    (e : Nat) (rest : List Nat) (h : (st e).gaveUp = true) :
    issue (released st undoOf asked) (e :: rest) = 0 := by
  have : (st e == .confirmed) = false := by
    cases hs : st e <;> simp [hs, Outbox.gaveUp] at h ⊢
  simp [issue, released, this]

/-- The issue a declaration gets is the first that is not released: every issue before it is
released, and it is not. -/
theorem issue_is_first_unreleased (rel : Nat → Bool) (chain : List Nat) :
    (∀ e ∈ chain.take (issue rel chain), rel e = true) ∧
      ∀ e, (chain.drop (issue rel chain)).head? = some e → rel e = false := by
  induction chain with
  | nil => simp [issue]
  | cons a t ih =>
    unfold issue
    cases ha : rel a
    · simp [ha]
    · simp only [if_true, List.take_succ_cons, List.drop_succ_cons]
      refine ⟨fun e he => ?_, ih.2⟩
      rcases List.mem_cons.mp he with h | h
      · rw [h]; exact ha
      · exact ih.1 e h

/-- The await of the issue a declaration got raises `EffectUndoneError` when that issue is
compensated. A compensated issue is kept, not released, exactly when the case declared its
undo. -/
theorem undone_kept_iff (st : Nat → Outbox) (undoOf : Nat → Option Nat) (asked : Nat → Bool)
    (e : Nat) (hs : st e = .confirmed) (hc : compensated st undoOf e = true) :
    released st undoOf asked e = false ↔ asked e = true := by
  cases ha : asked e <;> simp [released, hs, hc, ha]

/-- The next issue finds its key free of the issue before it: a released issue is compensated
and holds its key against no effect. -/
theorem released_frees_key (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid chosen asked : Nat → Bool) (f e : Nat) (h : released st undoOf asked f = true) :
    blocks st undoOf reissueOf valid chosen f e = false := by
  simp only [released, Bool.and_eq_true] at h
  exact compensated_frees_key st undoOf reissueOf valid chosen f e h.1.2

/-- The explicit reissue stays possible for a kept issue: `reissue=` accepts the
`EffectUndoneError`, and the compensated issue holds its key against no effect, whichever case
asked for the undo. -/
theorem undone_reissue_possible (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid chosen : Nat → Bool) (f e : Nat) (h : compensated st undoOf f = true) :
    reissueArg .undone = true ∧ blocks st undoOf reissueOf valid chosen f e = false :=
  ⟨rfl, compensated_frees_key st undoOf reissueOf valid chosen f e h⟩

/-! ## Maintain, commit and end -/

/-- A committed effect is never an orphan: no departure, stop or later run takes it back. -/
theorem committed_not_orphan (s : State) (e : Nat) (h : s.committed e = true) : ¬ Orphaned s e :=
  fun ho => by rw [ho.2.1] at h; cases h

/-- An effect a finished parent keeps for its child is never an orphan: the parent's end
keeps what its child still declares. -/
theorem kept_by_parent_not_orphan (s : State) (e : Nat) (h : s.keptByParent e = true) :
    ¬ Orphaned s e :=
  fun ho => by rw [ho.2.2] at h; cases h

/-- `kept_by_parent`: the parent ended with a sealed run that declares the child
(`parentEnded`), and the latest accepted run of the child (`childBase`) names the effect. -/
def keptBy (parentEnded : Bool) (childBase : Option Ownership.Run) (e : Nat) : Bool :=
  parentEnded && match childBase with
    | some r => r.names e
    | none => false

/-- An effect the child withdrew is not kept: its latest accepted run omits it, whatever its
earlier runs declared. -/
theorem withdrawn_not_kept (parentEnded : Bool) (r : Ownership.Run) (e : Nat)
    (h : r.names e = false) : keptBy parentEnded (some r) e = false := by
  simp [keptBy, h]

/-- A child with no accepted run has nothing kept. -/
theorem unaccepted_not_kept (parentEnded : Bool) (e : Nat) : keptBy parentEnded none e = false := by
  simp [keptBy]

/-- What is kept is what the child still declares, and only once the parent ended. -/
theorem kept_iff (parentEnded : Bool) (r : Ownership.Run) (e : Nat) :
    keptBy parentEnded (some r) e = true ↔ parentEnded = true ∧ r.names e = true := by
  simp [keptBy]

/-- `undoable:`: the effects `ctx.undo()` may undo, of those its case owns, newest confirmed
first. A committed effect is not among them. -/
def undoable (committed : Nat → Bool) (owned : List Nat) : List Nat :=
  owned.filter (!committed ·)

theorem undoable_not_committed (committed : Nat → Bool) (owned : List Nat) (e : Nat)
    (h : e ∈ undoable committed owned) : committed e = false := by
  simp only [undoable, List.mem_filter] at h
  simpa using h.2

/-- So no undo `ctx.undo()` declares, from `undoable:` or for an orphan, targets a committed
effect: the case's own list leaves it out, and it is no orphan. -/
theorem no_undo_of_committed (s : State) (owned : List Nat) (e : Nat) (h : s.committed e = true) :
    e ∉ undoable s.committed owned ∧ ¬ Orphaned s e :=
  ⟨fun hm => absurd h (by rw [undoable_not_committed s.committed owned e hm]; decide),
   committed_not_orphan s e h⟩

/-- `claims`: the business keys are claimed among live cases. An effect an ended case keeps
(`ended`: confirmed or failed, committed or declared by a finished case, and declared by no
live unfinished case) and an orphan a live case is updating in place (`updating`) hold no
key. Otherwise the lock is `blocks`. -/
def claims (ended updating : Nat → Bool) (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid chosen : Nat → Bool) (f e : Nat) : Bool :=
  !ended f && !updating f && blocks st undoOf reissueOf valid chosen f e

/-- An effect an ended case keeps frees its key: a later case may act on the same key. -/
theorem ended_frees_key (ended updating : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (f e : Nat) (h : ended f = true) :
    claims ended updating st undoOf reissueOf valid chosen f e = false := by
  simp [claims, h]

/-- An orphan being updated frees its key for the version that replaces it. -/
theorem updating_frees_key (ended updating : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (f e : Nat)
    (h : updating f = true) : claims ended updating st undoOf reissueOf valid chosen f e = false := by
  simp [claims, h]

/-- Among live cases the lock is the one of K5: every claim is a block, so each property of
`blocks` that says an effect waits holds of `claims` for an effect of a live case. -/
theorem claims_blocks (ended updating : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (f e : Nat)
    (h : claims ended updating st undoOf reissueOf valid chosen f e = true) :
    blocks st undoOf reissueOf valid chosen f e = true := by
  simp only [claims, Bool.and_eq_true] at h
  exact h.2

theorem claims_live (ended updating : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (f e : Nat)
    (he : ended f = false) (hu : updating f = false) :
    claims ended updating st undoOf reissueOf valid chosen f e = blocks st undoOf reissueOf valid chosen f e := by
  simp [claims, he, hu]

/-- `ended`, as the lock reads it: the effect has ended at this instant (`now`), or the
admission of another effect of its key recorded it (`marked`). -/
def endedFor (now marked : Nat → Bool) (f : Nat) : Bool := now f || marked f

/-- The rows of `ended` after the admission of `e`: the rows before it, and every other effect
of the key of `e` that has ended at the instant of the admission. -/
def admitMarks (keyOf : Nat → Nat) (now marked : Nat → Bool) (e f : Nat) : Bool :=
  marked f || (f != e && keyOf f == keyOf e && now f)

/-- `ended` is insert-only: an admission removes no row. -/
theorem marks_grow (keyOf : Nat → Nat) (now marked : Nat → Bool) (e f : Nat) (h : marked f = true) :
    admitMarks keyOf now marked e f = true := by
  simp [admitMarks, h]

/-- An admission records every ended effect of its key. -/
theorem admission_marks_ended (keyOf : Nat → Nat) (now marked : Nat → Bool) (e f : Nat)
    (hne : f ≠ e) (hk : keyOf f = keyOf e) (hn : now f = true) :
    admitMarks keyOf now marked e f = true := by
  simp [admitMarks, hne, hk, hn]

/-- A recorded effect claims no key, whatever the cases declare: `now` is any later instant. -/
theorem marked_frees_key (now marked updating : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool) (f e : Nat)
    (h : marked f = true) :
    claims (endedFor now marked) updating st undoOf reissueOf valid chosen f e = false := by
  simp [claims, endedFor, h]

/-- So an effect that had ended when another effect of its key was admitted never claims the
key again: not at a later instant `later` at which a case declares it again, and not against
any effect `g`. -/
theorem ended_never_reclaims (keyOf : Nat → Nat) (now later marked updating : Nat → Bool)
    (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat) (valid chosen : Nat → Bool)
    (e f g : Nat) (hne : f ≠ e) (hk : keyOf f = keyOf e) (hn : now f = true) :
    claims (endedFor later (admitMarks keyOf now marked e)) updating st undoOf reissueOf valid chosen
      f g = false :=
  marked_frees_key later _ updating st undoOf reissueOf valid chosen f g
    (admission_marks_ended keyOf now marked e f hne hk hn)

/-- An undo of `f` is in flight or `unknown`: it may write, or may have written. -/
def undoInFlight (st : Nat → Outbox) (undoOf : Nat → Option Nat) (f : Nat) : Bool :=
  match undoOf f with
  | some u => st u == .attempting || st u == .unknown
  | none => false

/-- `updates`, the part that reads the outbox: a confirmed orphan (`orphan`) may be updated in
place while no undo of it is in flight or `unknown`. -/
def updatable (orphan : Nat → Bool) (st : Nat → Outbox) (undoOf : Nat → Option Nat) (f : Nat) : Bool :=
  orphan f && st f == .confirmed && !compensated st undoOf f && !undoInFlight st undoOf f

/-- An admitted update replaces `f`: the admission of some `g` recorded `f` (`repl`), and `g`
is `attempting` or `unknown`. -/
def updateAdmitted (st : Nat → Outbox) (repl : Nat → Option Nat) (es : List Nat) (f : Nat) : Bool :=
  es.any fun g => repl g == some f && (st g == .attempting || st g == .unknown)

/-- An undo of `f` may be admitted: by the rule `wanted` (an undo case or an asked undo), and
while no admitted update replaces `f`. -/
def undoWanted (wanted : Nat → Bool) (st : Nat → Outbox) (repl : Nat → Option Nat) (es : List Nat)
    (f : Nat) : Bool :=
  wanted f && !updateAdmitted st repl es f

/-- No update is admitted for an effect while an undo of it is in flight or `unknown`. -/
theorem update_waits_for_undo (orphan : Nat → Bool) (st : Nat → Outbox) (undoOf : Nat → Option Nat)
    (f u : Nat) (hu : undoOf f = some u) (h : st u = .attempting ∨ st u = .unknown) :
    updatable orphan st undoOf f = false := by
  rcases h with h | h <;> simp [updatable, undoInFlight, hu, h]

/-- No undo is admitted for an effect while an admitted update replaces it. -/
theorem undo_waits_for_update (wanted : Nat → Bool) (st : Nat → Outbox) (repl : Nat → Option Nat)
    (es : List Nat) (f g : Nat) (hg : g ∈ es) (hr : repl g = some f)
    (h : st g = .attempting ∨ st g = .unknown) : undoWanted wanted st repl es f = false := by
  have : updateAdmitted st repl es f = true := by
    simp only [updateAdmitted, List.any_eq_true]
    exact ⟨g, hg, by rcases h with h | h <;> simp [hr, h]⟩
  simp [undoWanted, this]

/-- A failed undo wrote nothing, and an idle one has no request outstanding: neither keeps an
update from its target. -/
theorem settled_undo_allows_update (orphan : Nat → Bool) (st : Nat → Outbox)
    (undoOf : Nat → Option Nat) (f u : Nat) (hu : undoOf f = some u) (ho : orphan f = true)
    (hf : st f = .confirmed) (h : st u = .idle ∨ st u = .failed) :
    updatable orphan st undoOf f = true := by
  rcases h with h | h <;> simp [updatable, undoInFlight, compensated, hu, ho, hf, h]

/-- Case `c` converts `e`: it stands, and its latest run declares `e` with `ctx.commit`
(`commits`). -/
def Converts (s : State) (commits : Ownership.Run → Bool) (c : Nat) : Prop :=
  Stands s c ∧ newest (world s) c commits = true

/-- A case whose latest run is rolled back or failed converts nothing: a commitment is not
recorded on the word of a run that does not stand (K4). -/
theorem rolled_back_does_not_convert (s : State) (commits : Ownership.Run → Bool) (c : Nat)
    (h : newest (world s) c (fun n => n.status != .failed && !n.rolledBack) = false) :
    ¬ Converts s commits c := by
  intro ha
  rw [ha.1.2] at h
  cases h

/-! ## Seals, and the recursion of `cases` restated from Recursion.lean -/

/-- One row of `accepted`: run `run` is accepted for scope `scope`. The scope of a run's body
is the case scope. -/
structure Accept where
  run : Nat
  scope : Nat
  deriving DecidableEq

/-- The seal of a scope: its first acceptance, in commit order. -/
def sealOf (rows : List Accept) (scope : Nat) : Option Accept := rows.find? (·.scope == scope)

/-- A seal is final: the run a scope's seal names, and with it the output, stays whatever
rows follow. -/
theorem seal_is_final (rows more : List Accept) (scope : Nat) (a : Accept)
    (h : sealOf rows scope = some a) : sealOf (rows ++ more) scope = some a := by
  simp [sealOf, List.find?_append] at *
  simp [h]

/-- `cases` has one fixpoint, reached within `2 * D + 3` rounds, when child nesting is acyclic
with depth below `D` and no handler case, undo case or descendant of one declares an effect
that can be an orphan. The undo wait of `UndoAdmissible` is a conjunct of the gate, downstream
of `cases`, so it adds no edge to the recursion. -/
theorem cases_converges {C E : Type} (I : Recursion.Inst C E) (depth : C → Nat) (D : Nat)
    (der : C → Bool)
    (hdepth : ∀ p c, p ∈ I.cs → I.spawns p c = true → depth p < depth c)
    (hD : ∀ c, depth c < D)
    (hh : ∀ e c, e ∈ I.es → I.handler e c = true → der c = true)
    (hu : ∀ e c, e ∈ I.es → I.undo e c = true → der c = true)
    (hclosed : ∀ p c, p ∈ I.cs → I.spawns p c = true → der p = true → der c = true)
    (hclean : ∀ c e, c ∈ I.cs → der c = true → I.declares c e = true → I.past e = false) :
    Recursion.IsFix I (Recursion.iter I (2 * D + 3)) ∧
      ∀ s, Recursion.IsFix I s → s = Recursion.iter I (2 * D + 3) :=
  Recursion.converges_of_derived_clean I depth D der hdepth hD hh hu hclosed hclean

end MzAgents.Model

namespace MzAgents.Node

/-- A proof binds the visible result, the evidence to watch, and local declarations. -/
structure Proof (Value Read Action : Type) where
  value : Value
  reads : List Read
  declarations : List Action

variable {V R A : Type}

/-- A completed caller may keep its result while adopting the replacement evidence. -/
def rebind (caller : V → V) (old fresh : Proof V R A) : Proof V R A :=
  { fresh with value := caller old.value }

theorem rebind_matches_cold (caller : V → V) (old fresh : Proof V R A)
    (same : old.value = fresh.value) :
    rebind caller old fresh = { fresh with value := caller fresh.value } := by
  simp [rebind, same]

/-- The shortcut may propagate through any chain of unchanged pure callers. -/
theorem cutoff (chain : List (V → V)) (old fresh : Proof V R A)
    (same : old.value = fresh.value) :
    chain.foldl (fun v f => f v) old.value = chain.foldl (fun v f => f v) fresh.value := by
  rw [same]

/-- Invalidating a retained decision cannot turn it into an accepted empty decision. -/
def clears (current : Prop) (confirmed desired : A → Prop) (a : A) : Prop :=
  current ∧ confirmed a ∧ ¬desired a

theorem frozen (current : Prop) (confirmed desired : A → Prop) (stale : ¬current) :
    ∀ a, ¬clears current confirmed desired a :=
  fun _ h => stale h.1

end MzAgents.Node

namespace MzAgents.Pin

/-- A chain of current output edges preserves the source witness. -/
inductive Current {V : Type} (input : V) : V → Prop where
  | source : Current input input
  | consumer {published consumed : V} :
    Current input published → consumed = published → Current input consumed

theorem current_matches_source {V : Type} {input consumed : V}
    (h : Current input consumed) : consumed = input := by
  induction h with
  | source => rfl
  | consumer _ eq ih => exact eq.trans ih

end MzAgents.Pin

namespace MzAgents.Admission

variable {Key : Type}

/-- A resource must have no unresolved operation at the final gate. -/
def eligible (valid accepted : Prop) (desired pending busy : Key → Prop) (k : Key) : Prop :=
  valid ∧ ¬busy k ∧ ((accepted ∧ desired k) ∨ pending k)

theorem narrow {valid accepted : Prop} {desired pending busy : Key → Prop} {k : Key}
    (waiting : ¬accepted) (h : eligible valid accepted desired pending busy k) :
    valid ∧ ¬busy k ∧ pending k := by
  exact ⟨h.1, h.2.1, h.2.2.resolve_left (fun p => waiting p.1)⟩

/-- No partial subset of the terminal answers can release the caller. -/
theorem all_terminal (waits terminal : Key → Prop) :
    (¬ ∃ k, waits k ∧ ¬terminal k) ↔ ∀ k, waits k → terminal k := by
  classical
  constructor
  · intro h k w
    exact Classical.byContradiction (fun missing => h ⟨k, w, missing⟩)
  · intro h absent
    exact Exists.elim absent (fun k pair => pair.2 (h k pair.1))

end MzAgents.Admission

namespace MzAgents.Provider

/-- A reservation is replaced by the reported cost on settlement. -/
theorem settlement_bound (used reserved actual limit : Nat)
    (fits : used + reserved ≤ limit) (bound : actual ≤ reserved) :
    used + actual ≤ limit :=
  Nat.le_trans (Nat.add_le_add_left bound used) fits

/-- The half-open guarantee excludes an attempt ending at its boundary. -/
theorem retry_cutoff {now timeout cutoff : Nat} (expired : cutoff ≤ now + timeout) :
    ¬ now + timeout < cutoff :=
  Nat.not_lt.mpr expired

/-- Pruning removes only unreachable IDs. Every live lookup keeps its answer. -/
theorem retain {K V : Type} (live retiring : K → Prop)
    [DecidablePred retiring] (store : K → Option V) (safe : ∀ k, live k → ¬retiring k)
    (k : K) (needed : live k) :
    (if retiring k then none else store k) = store k := by
  simp [safe k needed]

end MzAgents.Provider

namespace MzAgents.Span

/-- The end is exclusive, even for a stop before the nominal boundary. -/
inductive Boundary (α : Type) where
  | blocked
  | stop (finish : Nat) (state : α)
  | more (finish : Nat) (state : α)

variable {α : Type}

/-- Only an exact continuation supplies the next position and state. -/
def compose (left : Boundary α) (right : Nat → α → Boundary α) : Boundary α :=
  match left with
  | .blocked => .blocked
  | .stop n s => .stop n s
  | .more n s => right n s

theorem stop_short (n : Nat) (s : α) (right : Nat → α → Boundary α) :
    compose (.stop n s) right = .stop n s := rfl

theorem no_passive_read (r₁ r₂ : Nat → α → Boundary α) :
    compose .blocked r₁ = compose .blocked r₂ := rfl

/-- Folding the remaining spans stops at the first non-continuation. -/
def run (start : Boundary α) (suffix : List (Nat → α → Boundary α)) : Boundary α :=
  suffix.foldl compose start

theorem blocked_prefix (suffix : List (Nat → α → Boundary α)) :
    run .blocked suffix = .blocked := by
  induction suffix with
  | nil => rfl
  | cons _ _ ih => exact ih

theorem stopped_prefix (n : Nat) (s : α) (suffix : List (Nat → α → Boundary α)) :
    run (.stop n s) suffix = .stop n s := by
  induction suffix with
  | nil => rfl
  | cons _ _ ih => exact ih

/-- A replacement prefix can contain different proofs. Equality at its
    boundary suffices for any number of remaining spans. -/
theorem cutoff (start : Boundary α) (old fresh suffix : List (Nat → α → Boundary α))
    (same : run start old = run start fresh) :
    run start (old ++ suffix) = run start (fresh ++ suffix) := by
  unfold run at *
  rw [List.foldl_append, List.foldl_append, same]

/-- Shared evaluation IDs retain ownership independently of the new prefix. -/
theorem shared_suffix {δ : Type} (old fresh suffix : List δ) (d : δ)
    (shared : d ∈ suffix) : d ∈ old ++ suffix ∧ d ∈ fresh ++ suffix := by
  simp [shared]

end MzAgents.Span

namespace MzAgents.Journal

/-- A successful fresh append extends a stream without changing any prior binding. -/
theorem old_position {α : Type} (xs : List α) (x : α) (i : Nat) (h : i < xs.length) :
    (xs ++ [x])[i]? = xs[i]? := by
  simp [List.getElem?_append, h]

theorem winner_stable {α : Type} (winner : α) (rest more : List α) :
    ((winner :: rest) ++ more).head? = some winner := rfl

end MzAgents.Journal

namespace MzAgents.Pool

/-- An owner can be added to an active set only once. -/
theorem exclusive {α : Type} (busy : List α) (key : α) (unique : busy.Nodup)
    (free : key ∉ busy) : (key :: busy).Nodup :=
  List.nodup_cons.mpr ⟨free, unique⟩

/-- The second admission checks the first reservation even if neither has settled. -/
theorem last_unit (used first second capacity : Nat)
    (full : used + first = capacity) (positive : 0 < second) :
    ¬ (used + first + second ≤ capacity) := by omega

theorem idle_only {α : Type} (busy : List α) (clean : busy = []) (key : α) :
    key ∉ busy := by simp [clean]

end MzAgents.Pool

namespace MzAgents.Certification

/-- Two proposals on a shared key cannot both certify before either closes.
    The second cut observes the earlier announcement. -/
theorem no_overlap (announce₁ check₁ close₁ check₂ : Nat)
    (first : announce₁ ≤ check₁) (ordered : check₁ ≤ check₂)
    (live : check₂ < close₁) (sole : ¬ (announce₁ ≤ check₂ ∧ check₂ < close₁)) :
    False := by omega

/-- Once an earlier publication is visible, a stale predecessor fails validation. -/
theorem no_stale (previous current : Nat) (advanced : previous < current) :
    current ≠ previous := by omega

/-- A durable reservation remains a fact when more proposals arrive. -/
theorem finality {α : Type} (id : α) (history more : List α)
    (sent : id ∈ history) : id ∈ history ++ more := List.mem_append_left _ sent

end MzAgents.Certification

namespace MzAgents.Certification

/-- A read before removal cannot pass validation after the end of the sweep. -/
theorem sweep_cut (pin removed cutoff : Nat) (old : pin ≤ removed) (last : removed ≤ cutoff) :
    ¬ (cutoff < pin) := by omega

end MzAgents.Certification

namespace MzAgents.Cycle

/-- A single budget projection of the closed transaction order. A skipped
    reservation settles to zero. Conflict retries contribute no new charge. -/
inductive Usage (limit : Nat) : Nat → Prop where
  | empty : Usage limit 0
  | reserve {used quote} (before : Usage limit used) (fits : used + quote ≤ limit) :
      Usage limit (used + quote)
  | settle {other quote actual} (before : Usage limit (other + quote)) (bounded : actual ≤ quote) :
      Usage limit (other + actual)
  | expire {other actual} (before : Usage limit (other + actual)) : Usage limit other

theorem capacity {limit used : Nat} (history : Usage limit used) : used ≤ limit := by
  induction history <;> omega

/-- Project a history onto one surviving reservation. A reply is retained
    across any number of losing settlement proposals. -/
inductive Phase (α : Type) where
  | reserved
  | skipped
  | answered (reply : α)
  | settled (reply : α)

inductive Run {α : Type} : Phase α → List α → Prop where
  | start : Run .reserved []
  | skip {log} (ready : Run .reserved log) : Run .skipped log
  | send {log} (ready : Run .reserved log) (r : α) : Run (.answered r) (r :: log)
  | conflict {log r} (pending : Run (.answered r) log) : Run (.answered r) log
  | settle {log r} (pending : Run (.answered r) log) : Run (.settled r) log

def expected {α : Type} : Phase α → List α
  | .reserved | .skipped => []
  | .answered r | .settled r => [r]

theorem exact_reply {α : Type} {phase : Phase α} {log : List α}
    (history : Run phase log) : log = expected phase := by
  induction history <;> simp_all [expected]

end MzAgents.Cycle

namespace MzAgents.NativeGraph

/-- A selected batch may link its new nodes to each other and to prior
    winners. Prior immutable edges stay inside the prior winners. -/
def Closed {α : Type} (edge : α → α → Prop) (nodes : α → Prop) : Prop :=
  ∀ a b, nodes a → edge a b → nodes b

theorem append_closed {α : Type} {edge : α → α → Prop} {old batch : α → Prop}
    (prior : Closed edge old)
    (links : ∀ a b, batch a → edge a b → old b ∨ batch b) :
    Closed edge (fun a => old a ∨ batch a) := by
  intro a b ha hab
  cases ha with
  | inl h => exact Or.inl (prior a b h hab)
  | inr h => exact links a b h hab

/-- The member view follows exact child identities from a selected root. -/
inductive Member {α : Type} (edge : α → α → Prop) (root : α) : α → Prop where
  | start : Member edge root root
  | child {a b} : Member edge root a → edge a b → Member edge root b

theorem no_losing_descendant {α : Type} {edge : α → α → Prop} {wins : α → Prop}
    {root node : α} (closed : Closed edge wins) (selected : wins root)
    (reachable : Member edge root node) : wins node := by
  induction reachable with
  | start => exact selected
  | child _ link ih => exact closed _ _ ih link

end MzAgents.NativeGraph

namespace MzAgents.History

/-- Conflict checks project the successful order onto each accessed key.
    The empty projection has version zero. -/
def version : List Nat → Nat
  | [] => 0
  | t :: ts => max t (version ts)

theorem version_le (epochs : List Nat) (pin : Nat) :
    version epochs ≤ pin ↔ ∀ t ∈ epochs, t ≤ pin := by
  induction epochs with
  | nil => simp [version]
  | cons t ts ih => simp [version, Nat.max_le, ih]

/-- Replace the closed part by its greatest epoch. The open suffix can
    contain any finite sequence of later successful writes. -/
theorem compact (tail prior : List Nat) :
    version (tail ++ prior) = version (tail ++ [version prior]) := by
  induction tail with
  | nil => simp [version]
  | cons t ts ih => simp [version, ih]

/-- A transaction checks all touched keys, including read-only accesses.
    Different keys may have different last writes before the same cut. -/
theorem same_verdict {K : Type} (reads : K → Prop) (tail prior : K → List Nat) (pin : Nat) :
    (∀ k, reads k → ∀ t ∈ tail k ++ prior k, t ≤ pin) ↔
    (∀ k, reads k → version (tail k ++ [version (prior k)]) ≤ pin) := by
  constructor
  · intro valid k used
    rw [← compact, version_le]
    exact valid k used
  · intro valid k used
    rw [← version_le, compact]
    exact valid k used

end MzAgents.History

namespace MzAgents.Quota

/-- Between a pin and admission, usage can increase only by new successful
    reservations. Settlements, skips and expiry can only decrease usage. -/
theorem safe (atPin now capacity before admitted quote : Nat)
    (within : atPin ≤ capacity)
    (bound : now ≤ atPin + admitted)
    (fits : before + admitted + quote ≤ before + (capacity - atPin)) :
    now + quote ≤ capacity := by
  omega

/-- A checkpoint replaces all earlier successful debits by their sum.
    Quotes remain absolute even when active usage has since fallen. -/
theorem compact (prior tail : List Nat) (quote ceiling : Nat) :
    (prior ++ tail).sum + quote ≤ ceiling ↔
      ([prior.sum] ++ tail).sum + quote ≤ ceiling := by
  simp [List.sum_append]

/-- An exact reply does not need a fresh pin for any budget. -/
theorem refund (other reserved actual capacity : Nat)
    (bounded : actual ≤ reserved) (room : other + reserved ≤ capacity) :
    other + actual ≤ capacity := by
  omega

end MzAgents.Quota

namespace MzAgents.Life

structure Hold where
  owner : Nat
  target : Nat
  receipt : Nat
  since : Nat

inductive State where
  | absent
  | held (h : Hold)
  | permanent (h : Hold)

def transfer (s : State) (owner target now delay : Nat) (live : Bool) : State :=
  match s with
  | .held h =>
    if live ∧ owner = h.owner ∧ target = h.target ∧ h.since + delay ≤ now
    then .permanent h else s
  | _ => s

theorem exact (h h' : Hold) (owner target now delay : Nat) (live : Bool)
    (win : transfer (.held h) owner target now delay live = .permanent h') :
    h = h' ∧ live ∧ owner = h.owner ∧ target = h.target ∧ h.since + delay ≤ now := by
  simp only [transfer] at win
  split at win
  · rename_i ok
    exact ⟨by injection win, ok⟩
  · contradiction

def replace (s : State) (owner target receipt : Nat) : State :=
  match s with
  | .held h => if owner = h.owner then .held { h with target, receipt } else s
  | _ => s

theorem continuous (h : Hold) (target receipt : Nat) :
    replace (.held h) h.owner target receipt = .held ⟨h.owner, target, receipt, h.since⟩ := by
  simp [replace]

theorem permanent (h : Hold) (owner target receipt : Nat) :
    replace (.permanent h) owner target receipt = .permanent h := rfl

/-- Prefix replay pushes only the operation IDs earned by this command. -/
def push (owner : Nat) (stack : List Nat) (op : Nat × Nat) : List Nat :=
  if op.1 = owner then op.2 :: stack else stack

theorem ownedReverse (owner : Nat) (ops : List (Nat × Nat)) (stack : List Nat) :
    ops.foldl (push owner) stack =
      ((ops.filter fun op => op.1 == owner).map Prod.snd).reverse ++ stack := by
  induction ops generalizing stack with
  | nil => simp
  | cons op ops ih =>
    by_cases h : op.1 = owner <;> simp [ih, push, h]

/-- Other providers' refusals preserve the same negative witness until
    the next successful transition of the resource. -/
theorem stableRefusal (seen : List (Nat × Nat)) (request other : Nat × Nat)
    (known : request ∈ seen) : request ∈ other :: seen := by
  exact List.mem_cons_of_mem other known

end MzAgents.Life

namespace MzAgents.Freeze

/-- An encoded local result can include the JSON text "null".
    Absence here means the copy did not happen. -/
def copy (answer : String) (authorized : Bool) : Option String :=
  if authorized then some answer else none

/-- A guard must cover every earlier surviving write that can invalidate
    the checked proof. Extra guards can reject a valid copy conservatively. -/
theorem safe (answer : String) (live : Bool) (changed guards : List Nat)
    (covers : ∀ k ∈ changed, k ∈ guards)
    (accepted : copy answer live = some answer)
    (noConflict : ∀ k ∈ guards, k ∉ changed) :
    live = true ∧ changed = [] := by
  constructor
  · cases live <;> simp_all [copy]
  · cases changed with
    | nil => rfl
    | cons k rest =>
      have mem : k ∈ k :: rest := by simp
      exact False.elim (noConflict k (covers k mem) mem)

/-- Two continuations of the same prefix can disagree at delivery.
    No immutable decision at that prefix matches both. -/
theorem noEarlyDecision (answer : String) (decision : Option String) :
    ¬ (decision = copy answer true ∧ decision = copy answer false) := by
  simp [copy]
  grind

/-- Once a terminal step is sealed, earlier issues still govern replay,
    including earlier uses of the same child. -/
theorem sealedPrefix (issues : List Nat) (slot : Nat) :
    (issues.filter (fun i => i < slot)).isEmpty = true ↔ ∀ i ∈ issues, slot ≤ i := by
  induction issues with
  | nil => simp
  | cons i rest ih =>
    by_cases h : i < slot <;> simp [h, ih] <;> omega

end MzAgents.Freeze
