/-
The static rules of the model (formal/MODEL.md), in Lean 4 core (no Mathlib).

One state at one timestamp. The derived relations are defined here once, over the definitions
of Ownership.lean, Undo.lean, Conflict.lean and Recursion.lean, and every theorem holds for
every state. The dynamic rules (K1, K5, K7 and recovery) are in formal/spec/Model.tla.

Check with:  ./check.sh          (compiles the five record files, then this one, silent on success)
             ./check.sh axioms   (prints the axioms every theorem of this file depends on)

What this file adds to the record files:
* `base`, `sealedRun`: the one commitment fact is the acceptance of a run. The base of a case is
  its newest accepted run. The case is finished when its base asked to end the case, and that
  run is the sealed run. No seal row for a case exists.
* `caseRuns`: a finished case shows only its sealed run (A1 with A2).
* `Stands`, `Decided`: the levels of commitment, each a conjunct on the one before.
* `Declared`, `Asker`, `UndoAdmissible`: one stored table of declarations. An undo waits for
  every live case that asked for its target, itself or through a child (C1 with C2 and C3).
* `wants`, `pool`: a conflict counts what each live case wants for a key (D1, per case).
* `compensated`: an effect is compensated when the outbox has its undo confirmed.
* `yields`, `blocks`, `admissible`: the key as a lock that a failed or an unknown effect gives
  up to its reissue and to no other effect (F1, and the reissue of an unknown effect).
* `attempt`, `answer`: the two steps of the gate as functions of the outbox state, which an
  undo takes like any other effect. An `unknown` answer is not a refusal.
* `Asks`, `Waited`, `AskedUndo`: the undo of an effect that its owners ask for.
* `onUnknown`: the read of an operator's decision on an `unknown` effect.
* `prune`: maintenance deletes the runs that are not owning runs and changes no relation.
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

/-- A recorded run. `run.accepted`: the Settler accepted it. `ends`: it asked to end its case. -/
structure Rec where
  run : Ownership.Run
  ends : Bool := false

/-- The rows the static rules read.
`runs c`: the recorded runs of case `c`, newest first, runs recorded after it finished included.
`pastGate e`: the outbox has `e` attempting or confirmed, and `e` is not compensated. -/
structure State where
  ids : List Nat
  runs : Nat → List Rec
  root : Nat → Bool
  cancelled : Nat → Bool
  pastGate : Nat → Bool

/-- The base of a case: its newest accepted run. -/
def base (rs : List Rec) : Option Rec := rs.find? fun r => fix.completed r.run

/-- The case seal is the acceptance of a run that asked to end the case. -/
def sealedRun (s : State) (c : Nat) : Option Ownership.Run :=
  match base (s.runs c) with
  | some r => if r.ends then some r.run else none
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
  cancelled := s.cancelled
  pastGate := s.pastGate

/-! ## The derived relations -/

/-- `cases`: the case exists. -/
def Cases (s : State) (c : Nat) : Prop := Live (world s) (childRel fix (world s)) c
/-- `owned`: case `c` has a declaration of effect `e`, held or not. -/
def owned (s : State) (c e : Nat) : Bool := ownRel fix (world s) c e
/-- `orphaned`: past the gate, and no case that exists owns it. -/
def Orphaned (s : State) (e : Nat) : Prop :=
  Ownership.Orphaned (world s) (childRel fix (world s)) (ownRel fix (world s)) e
/-- `settled`. -/
def Settled (s : State) (c : Nat) : Prop := Ownership.Settled (world s) c
/-- The ownership conjuncts of `admissible`. -/
def Wanted (s : State) (e : Nat) : Prop := GateOpen fix (world s) e
/-- A case stands: settled, and its latest run is neither failed nor rolled back. -/
def Stands (s : State) (c : Nat) : Prop :=
  Settled s c ∧ newest (world s) c (fun n => n.status != .failed && !n.rolledBack) = true
/-- A case is decided: it stands, and its latest run is accepted. -/
def Decided (s : State) (c : Nat) : Prop := Stands s c ∧ newest (world s) c fix.completed = true

/-! ## The levels of commitment -/

/-- The levels nest: a decided case stands, a case that stands is settled, a settled case
exists. -/
theorem levels_nest (s : State) (c : Nat) :
    (Decided s c → Stands s c) ∧ (Stands s c → Settled s c) ∧ (Settled s c → Cases s c) :=
  ⟨fun h => h.1, fun h => h.1, fun h => settled_live fix (world s) c h⟩

/-- `Decided` is "settled, and the latest run is done, accepted and not rolled back". -/
theorem decided_iff (s : State) (c : Nat) :
    Decided s c ↔
      Settled s c ∧ newest (world s) c (fun n => n.isDone && n.accepted && !n.rolledBack) = true := by
  unfold Decided Stands newest
  cases (world s).runs c with
  | nil => simp
  | cons n rest =>
    simp only [fix, Ownership.Run.isDone]
    cases n.status <;> cases n.rolledBack <;> cases n.accepted <;> simp

/-! ## A finished case is its sealed run (A1, A2) -/

theorem asSealed_names (r : Ownership.Run) (e : Nat) : (asSealed r).names e = r.names e := rfl

theorem asSealed_completed (r : Ownership.Run) (h : fix.completed r = true) :
    fix.completed (asSealed r) = true := h

/-- The sealed run is done and accepted: the case seal is an acceptance. -/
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

/-- The owning run of a finished case is its sealed run, and no other. -/
theorem sealed_owning (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r) :
    Ownership.owning fix (caseRuns s c) = [asSealed r] := by
  simp [caseRuns, hs, Ownership.owning, asSealed_completed r (sealed_accepted s c r hs)]

/-- A finished case owns exactly what its sealed run names. -/
theorem sealed_owns (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r)
    (e : Nat) : owned s c e = r.names e := by
  simp [owned, ownRel, owns, ownAny, world, sealed_owning s c r hs, asSealed_names]

/-- A finished case exists whatever its parent declares, and whatever its parent records
after: the case seal is a root. With `sealed_owns`, a parent that drops a finished child
withdraws nothing of it. -/
theorem finished_exists (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r)
    (hx : s.cancelled c = false) : Cases s c :=
  ⟨0, by simp [liveN, World.base, world, hx, hs]⟩

/-- A finished case is decided: it stands, and it never keeps an undo waiting. -/
theorem finished_decided (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r)
    (hx : s.cancelled c = false) : Decided s c := by
  have hc := sealed_accepted s c r hs
  have hset : Settled s c := ⟨0, by simp [liveN, World.base, world, hx, hs]⟩
  refine ⟨⟨hset, ?_⟩, ?_⟩
  · simp only [fix, Ownership.Run.isDone] at hc
    simp only [newest, world, caseRuns, hs, asSealed]
    cases hst : r.status <;> simp [hst] at hc ⊢
  · simpa [newest, world, caseRuns, hs] using asSealed_completed r hc

/-- No effect of a sealed run is an orphan, whatever was recorded after the seal. -/
theorem sealed_effect_not_orphan (s : State) (c : Nat) (r : Ownership.Run) (hc : c ∈ s.ids)
    (hs : sealedRun s c = some r) (hx : s.cancelled c = false)
    (e : Nat) (he : r.names e = true) : ¬ Orphaned s e := by
  rintro ⟨_, h⟩
  have := h c hc (finished_exists s c r hs hx)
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
    simpa only [Orphaned, hw] using h
  | none =>
    have hw := record_world s c r ha hs
    have hc : fix.completed r.run = false := by simp [fix, ha]
    simp only [Orphaned, hw] at h
    exact tree_hold fix (world s) c r.run hc e h

/-- Withdrawal is a decision. If an effect is an orphan and a run the engine reads names it,
a newer run of that case that is done and accepted omits it, and so does every run after. -/
theorem orphan_only_if_decided (s : State) (e : Nat) (h : Orphaned s e)
    (c : Nat) (hc : c ∈ s.ids) (hl : Cases s c) (r : Ownership.Run) (hr : r ∈ caseRuns s c)
    (hn : r.names e = true) :
    ∃ pre d post, caseRuns s c = pre ++ d :: post ∧ d.isDone = true ∧ d.accepted = true ∧
      d.names e = false ∧ (∀ x ∈ pre, x.names e = false) ∧ r ∈ post :=
  fix_orphan_only_if_decided (world s) e h c hc hl r hr hn

/-! ## The gate's ownership conjuncts (A3, K4) -/

/-- An effect that may commit has a settled owner whose latest run names it, did not fail and
is not rolled back. This covers effects of reached sealed scopes. -/
theorem wanted_has_standing_owner (s : State) (e : Nat) (h : Wanted s e) :
    ∃ c ∈ s.ids, Settled s c ∧ ∃ n rest, caseRuns s c = n :: rest ∧
      n.status ≠ .failed ∧ n.rolledBack = false ∧ n.names e = true :=
  fix_gate_needs_valid_owner (world s) e h

/-- An effect every declaration of which is held, or is of an unsettled case, may not commit. -/
theorem held_never_wanted (s : State) (e : Nat)
    (h : ∀ c ∈ s.ids, Settled s c → unheld fix (·.names e) (caseRuns s c) = false) :
    ¬ Wanted s e :=
  held_never_commits fix (world s) e h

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

/-- A decided case has a latest run that is done, accepted and not rolled back. -/
theorem decided_latest (s : State) (c : Nat) (h : Decided s c) :
    ∃ n rest, caseRuns s c = n :: rest ∧ n.isDone = true ∧ n.accepted = true ∧
      n.rolledBack = false := by
  obtain ⟨_, hn⟩ := (decided_iff s c).mp h
  unfold newest at hn
  simp only [world] at hn
  cases hr : caseRuns s c with
  | nil => simp [hr] at hn
  | cons n rest =>
    simp [hr] at hn
    exact ⟨n, rest, rfl, hn.1.1, hn.1.2, hn.2⟩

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

/-- What every relation reads of a case's runs: its owning runs and its latest run. -/
theorem prune_runs (s : State) (c : Nat) (pre post : List Rec) (d : Rec)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d.run = true) (x : Nat) :
    sealedRun (s.prune c (pre ++ [d])) x = sealedRun s x ∧
    Ownership.owning fix (caseRuns (s.prune c (pre ++ [d])) x) = Ownership.owning fix (caseRuns s x) ∧
    (caseRuns (s.prune c (pre ++ [d])) x).head? = (caseRuns s x).head? := by
  by_cases hx : x = c
  · subst hx
    have h1 : sealedRun (s.prune x (pre ++ [d])) x = sealedRun s x := by
      simp [sealedRun, State.prune, hr, base_older pre post d hd]
    refine ⟨h1, ?_⟩
    simp only [caseRuns, h1]
    cases hs : sealedRun s x with
    | some q => simp
    | none =>
      simp only [State.prune, if_true, hr, List.map_append, List.map_cons, List.map_nil]
      exact ⟨(older_runs_irrelevant fix _ _ d.run hd).symm, (head_append_cons _ d.run _).symm⟩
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
theorem maintenance_invisible (s : State) (c : Nat) (pre post : List Rec) (d : Rec)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d.run = true) :
    let s' := s.prune c (pre ++ [d])
    (∀ x e, owned s' x e = owned s x e) ∧
    (∀ x, Cases s' x ↔ Cases s x) ∧
    (∀ x, Settled s' x ↔ Settled s x) ∧
    (∀ e, Orphaned s' e ↔ Orphaned s e) ∧
    (∀ x, Stands s' x ↔ Stands s x) ∧
    (∀ x, Decided s' x ↔ Decided s x) := by
  intro s'
  have hp := fun x => (prune_runs s c pre post d hr hd x).2
  have hfin : ∀ x, (world s').finished x = (world s).finished x := by
    intro x
    simp only [world]
    rw [(prune_runs s c pre post d hr hd x).1]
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
    liveN_congr _ _ _ _ rfl (fun x => by simp only [World.base, hfin]; rfl) (fun _ => rfl) hD
  have hset : ∀ n x, liveN (world s') (commitsChild (world s')) n x =
      liveN (world s) (commitsChild (world s)) n x :=
    liveN_congr _ _ _ _ rfl (fun x => by simp only [World.base, hfin]; rfl) (fun _ => rfl) hC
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

/-- Deleting the runs recorded after the case seal changes nothing the engine reads. With
`maintenance_invisible`: the stale runs are the recorded runs that are not owning runs. -/
theorem late_maintenance_invisible (s : State) (c : Nat) (pre post : List Rec) (d : Rec)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d.run = true) (he : d.ends = true)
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
        simp [sealedRun, hr, base_newer pre post d hd hp, he]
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

/-- `f` yields its key to `e`: `f` gave up, `e` is declared as the reissue of `f`, and a valid
run declares `e`. For an `unknown` effect that declaration is the operator's choice. -/
def yields (st : Nat → Outbox) (reissueOf : Nat → Option Nat) (valid : Nat → Bool) (f e : Nat) :
    Bool :=
  (st f).gaveUp && reissueOf e == some f && valid e

/-- `key_holders`, as `e` reads it: `f` holds the key against `e` while it is not idle. A
`retryable` row gives the key back, and so does the `confirmed` row of the undo of `f`. An effect that gave up yields it to its reissue
alone. -/
def blocks (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool)
    (f e : Nat) : Bool :=
  !(st f).isIdle && !compensated st undoOf f && !yields st reissueOf valid f e

/-- `admissible`: wanted, idle, and no effect of `es` holds its key against it. `wanted` is the
ownership and conflict conjuncts, or `UndoAdmissible` for an undo. -/
def admissible (wanted : Nat → Bool) (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat) (e : Nat) : Bool :=
  wanted e && (st e).isIdle &&
    es.all fun f => !(keyOf f == keyOf e && blocks st undoOf reissueOf valid f e)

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
    (valid : Nat → Bool) (f e : Nat) (h : compensated st undoOf f = true) :
    blocks st undoOf reissueOf valid f e = false := by
  simp [blocks, h]

/-- An effect that is not idle is never admissible, whether or not it still
holds its key. A failed or an unknown effect that gave its key to a reissue stays as it is. -/
theorem final_never_admissible (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e : Nat) (h : (st e).isIdle = false) :
    admissible wanted st undoOf reissueOf valid keyOf es e = false := by
  simp [admissible, h]

/-- One holder per key: an effect is admissible only when no effect holds its key against it. -/
theorem admissible_key_free (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e : Nat) (h : admissible wanted st undoOf reissueOf valid keyOf es e = true)
    (f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) :
    blocks st undoOf reissueOf valid f e = false := by
  simp only [admissible, Bool.and_eq_true, List.all_eq_true] at h
  have := h.2 f hf
  simpa [hk] using this

/-- An effect that gave up holds its key against everything but its validly declared reissue. -/
theorem gave_up_blocks (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid : Nat → Bool) (f e : Nat) (h : (st f).gaveUp = true)
    (hc : compensated st undoOf f = false) :
    blocks st undoOf reissueOf valid f e = !(reissueOf e == some f && valid e) := by
  unfold blocks yields
  cases hst : st f <;> simp [hst, Outbox.gaveUp, Outbox.isIdle, hc] at h ⊢

/-- A reissue releases the key to the reissue alone. An effect that is not the reissue of `f`
is never admissible while `f` is not idle and not compensated, whatever reissue of `f` is
declared. So no other version of the key takes the place of an `unknown` effect. -/
theorem not_reissue_blocked (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (ho : (st f).isIdle = false)
    (hc : compensated st undoOf f = false) (hr : reissueOf e ≠ some f) :
    admissible wanted st undoOf reissueOf valid keyOf es e = false := by
  have hb : blocks st undoOf reissueOf valid f e = true := by
    simp [blocks, yields, ho, hc, hr]
  cases h : admissible wanted st undoOf reissueOf valid keyOf es e with
  | false => rfl
  | true =>
    have := admissible_key_free wanted st undoOf reissueOf valid keyOf es e h f hf hk
    rw [hb] at this
    cases this

/-- Without a valid declaration of its reissue, an effect that gave up keeps its key. -/
theorem gave_up_keeps_key (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (hg : (st f).gaveUp = true)
    (hc : compensated st undoOf f = false) (hv : valid e = false) :
    admissible wanted st undoOf reissueOf valid keyOf es e = false := by
  have hb : blocks st undoOf reissueOf valid f e = true := by
    rw [gave_up_blocks st undoOf reissueOf valid f e hg hc]
    simp [hv]
  cases h : admissible wanted st undoOf reissueOf valid keyOf es e with
  | false => rfl
  | true =>
    have := admissible_key_free wanted st undoOf reissueOf valid keyOf es e h f hf hk
    rw [hb] at this
    cases this

/-- A `failed` effect keeps its key. While `f` is `failed`, no effect of its key is admissible
unless it is declared as the reissue of `f`, whatever any case wants and whatever an operator
resolved. -/
theorem failed_keeps_key (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (hs : st f = .failed)
    (hc : compensated st undoOf f = false) (hr : reissueOf e ≠ some f) :
    admissible wanted st undoOf reissueOf valid keyOf es e = false :=
  not_reissue_blocked wanted st undoOf reissueOf valid keyOf es e f hf hk (by simp [hs, Outbox.isIdle])
    hc hr

/-- The reissue of a failed or an unknown effect is admissible when it is wanted, a valid run
declares it, it is idle, and every other effect of its key is idle,
compensated, or the effect it reissues, which gave up. -/
theorem reissue_admissible (wanted : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (r : Nat) (ha : wanted r = true) (hv : valid r = true) (ho : (st r).isIdle = true)
    (hfree : ∀ f ∈ es, keyOf f = keyOf r →
      (st f).isIdle = true ∨ compensated st undoOf f = true ∨
        ((st f).gaveUp = true ∧ reissueOf r = some f)) :
    admissible wanted st undoOf reissueOf valid keyOf es r = true := by
  simp only [admissible, ha, ho, Bool.true_and, List.all_eq_true]
  intro f hf
  by_cases hk : keyOf f = keyOf r
  · rcases hfree f hf hk with h | h | ⟨h, hr⟩
    · simp [blocks, h]
    · simp [blocks, h]
    · simp [blocks, yields, h, hr, hv]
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

/-- No effect of `os` with an undo that a case asking for `u` owns is in flight or was
confirmed later than `o`. -/
def AskedOrder (s : State) (u : Nat) (os : List Undo.Orphan) (o : Undo.Orphan) : Prop :=
  ∀ n ∈ os, n.id ≠ o.id → n.hasUndo = true →
    (∃ c ∈ s.ids, Asks s u c ∧ owned s c n.id = true) → n.confirmed = true ∧ n.later o = false

/-- The undo `u` of the confirmed effect `o` may be admitted at the request of its owners:
some case asks for it, every case that exists and owns `o` asks for it, every other asker
that exists is decided, and `o` is next in the order of the cases that ask. -/
def AskedUndo (d : Declared) (s : State) (u : Nat) (os : List Undo.Orphan) (o : Undo.Orphan) :
    Prop :=
  o.confirmed = true ∧ (∃ c ∈ s.ids, Asks s u c) ∧
    (∀ c ∈ s.ids, Cases s c → owned s c o.id = true → Asks s u c) ∧
    (∀ c ∈ s.ids, Waited d s u o.id c → Cases s c → Decided s c) ∧ AskedOrder s u os o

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
  fun h => hu (h.2.2.2.1 c hc hw hl)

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

/-- Newest first for an asked undo: it waits for every effect with an undo that an asking
case owns and that is in flight or was confirmed later. -/
theorem asked_undo_newest_first (d : Declared) (s : State) (u : Nat) (os : List Undo.Orphan)
    (o n : Undo.Orphan) (hn : n ∈ os) (hne : n.id ≠ o.id) (hu : n.hasUndo = true)
    (c : Nat) (hc : c ∈ s.ids) (ha : Asks s u c) (ho : owned s c n.id = true)
    (hl : n.confirmed = false ∨ n.later o = true) : ¬ AskedUndo d s u os o := by
  intro h
  have := h.2.2.2.2 n hn hne hu ⟨c, hc, ha, ho⟩
  cases hl with
  | inl hf => rw [hf] at this; cases this.1
  | inr ht => rw [ht] at this; cases this.2

/-- An orphan has no owner among the cases that exist, so the two arms of the undo rule
never hold for one target on the word of one owner. -/
theorem orphan_has_no_owner (s : State) (e c : Nat) (h : Orphaned s e) (hc : c ∈ s.ids)
    (hl : Cases s c) : owned s c e = false :=
  h.2 c hc hl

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

/-- What a body does after it reads the decision key of an `unknown` effect it awaited. -/
inductive Step where
  | wait | reissue | proceed | fail
  deriving DecidableEq

/-- The read of the decision key. No decision: the body waits. -/
def onUnknown : Option Choice → Step
  | none => .wait
  | some .reissue => .reissue
  | some .done => .proceed
  | some .abandon => .fail

/-- H9 by construction: the body declares the reissue of an `unknown` effect only when the
decision it read is `reissue`. -/
theorem reissue_needs_decision (d : Option Choice) (h : onUnknown d = .reissue) :
    d = some .reissue := by
  cases d with
  | none => cases h
  | some c => cases c <;> first | rfl | cases h

/-- Without a decision the body waits, and with one it does not. -/
theorem undecided_waits (d : Option Choice) : onUnknown d = .wait ↔ d = none := by
  cases d with
  | none => simp [onUnknown]
  | some c => cases c <;> simp [onUnknown]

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
