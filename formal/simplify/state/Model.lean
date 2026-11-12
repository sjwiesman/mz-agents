/-
The static rules of the execution model (MODEL.md in this directory), in Lean 4 core (no Mathlib).

One state at one timestamp. The derived relations of the model are defined here once, over
the definitions of Ownership.lean, Undo.lean, Conflict.lean and Recursion.lean in formal/lean,
and every theorem holds for every state. The dynamic rules (K1, K5, K7 and recovery) are in
Model.tla.

Check with:  ./lean-check.sh   (compiles the five record files, then this one, silent on success)

What this file defines over the record files:
* `sealedRun`, `caseRuns`: the case seal is the acceptance of a run that asked to end its case.
  A finished case shows only that run.
* `sealOf`: the seal of a scope is its first acceptance.
* `Decided`, `Asker`, `UndoAdmissible`: an undo waits for every live case that asked for its
  target, itself or through a child, read from the one table `declared`.
* `wants`, `pool`: a conflict counts what each live case wants for a key.
* `compensated`, `yields`, `blocks`, `eligible`: the key as a lock. A confirmed undo frees the
  key of its target. A failed or an unknown effect gives the key up to its reissue and to no
  other effect.
* `retryRow`: the retry recheck, which an undo takes like any other effect.
* `prune`: maintenance deletes runs older than a completed run and changes no relation.
-/
import Kernel
import Ownership
import Undo
import Conflict
import Recursion

namespace MzAgents.Model
open MzAgents.Ownership

/-! ## State -/

/-- The rows the static rules read.
`runs c`: the recorded runs of case `c`, newest first, runs recorded after its seal included.
`ends r`: run `r` asked to end its case.
`pastGate e`: the outbox has `e` attempting, retryable or confirmed, and not compensated. -/
structure State where
  ids : List Nat
  runs : Nat → List Ownership.Run
  ends : Ownership.Run → Bool
  root : Nat → Bool
  cancelled : Nat → Bool
  pastGate : Nat → Bool

/-- The case seal: the accepted run of `c` that asked to end the case. No table stores it. -/
def sealedRun (s : State) (c : Nat) : Option Ownership.Run :=
  (s.runs c).find? fun r => r.isDone && r.accepted && s.ends r

/-- A case seal is the acceptance of its run, and the reads of a finished case are not live. -/
def asSealed (r : Ownership.Run) : Ownership.Run := { r with accepted := true, rolledBack := false }

/-- `case_runs`: the runs the engine reads. A finished case shows its sealed run and no other. -/
def caseRuns (s : State) (c : Nat) : List Ownership.Run :=
  match sealedRun s c with
  | some r => [asSealed r]
  | none => s.runs c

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
/-- A case is decided: settled, and its latest run is done, accepted and not rolled back. -/
def Decided (s : State) (c : Nat) : Prop :=
  Settled s c ∧ newest (world s) c (fun n => n.isDone && n.accepted && !n.rolledBack) = true

/-! ## A finished case is its sealed run (A1, A2) -/

theorem asSealed_names (r : Ownership.Run) (e : Nat) : (asSealed r).names e = r.names e := rfl

theorem asSealed_completed (r : Ownership.Run) (h : r.isDone = true) : fix.completed (asSealed r) = true := by
  simp only [fix, asSealed, Ownership.Run.isDone] at h ⊢
  simp [h]

/-- The sealed run is a recorded run that is done, accepted and asked to end the case. -/
theorem sealed_is_accepted (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r) :
    r ∈ s.runs c ∧ r.isDone = true ∧ r.accepted = true ∧ s.ends r = true := by
  have hm := List.mem_of_find?_eq_some hs
  have hp := List.find?_some hs
  simp only [Bool.and_eq_true] at hp
  exact ⟨hm, hp.1.1, hp.1.2, hp.2⟩

/-- The owning run of a finished case is its sealed run, and no other. -/
theorem sealed_owning (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r) :
    Ownership.owning fix (caseRuns s c) = [asSealed r] := by
  have hd := (sealed_is_accepted s c r hs).2.1
  simp [caseRuns, hs, Ownership.owning, asSealed_completed r hd]

/-- A finished case owns exactly what its sealed run names. -/
theorem sealed_owns (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r)
    (e : Nat) : owned s c e = r.names e := by
  simp [owned, ownRel, owns, ownAny, world, sealed_owning s c r hs, asSealed_names]

/-- No effect of a sealed run is an orphan, whatever was recorded after the seal. -/
theorem sealed_effect_not_orphan (s : State) (c : Nat) (r : Ownership.Run) (hc : c ∈ s.ids)
    (hs : sealedRun s c = some r) (hx : s.cancelled c = false)
    (e : Nat) (he : r.names e = true) : ¬ Orphaned s e := by
  rintro ⟨_, h⟩
  have hl : Live (world s) (childRel fix (world s)) c :=
    ⟨0, by simp [liveN, World.base, world, hx, hs]⟩
  have := h c hc hl
  have ho : ownRel fix (world s) c e = r.names e := sealed_owns s c r hs e
  rw [ho, he] at this
  cases this

/-- A finished case exists whatever its parent declares, and whatever its parent records
after: the case seal is a root. With `sealed_owns`, a parent that drops a finished child
withdraws nothing of it. -/
theorem finished_exists (s : State) (c : Nat) (r : Ownership.Run) (hs : sealedRun s c = some r)
    (hx : s.cancelled c = false) : Cases s c :=
  ⟨0, by simp [liveN, World.base, world, hx, hs]⟩

/-- Case `c` records one more run. -/
def State.record (s : State) (c : Nat) (r : Ownership.Run) : State :=
  { s with runs := fun x => if x = c then r :: s.runs x else s.runs x }

/-- A recorded run has no acceptance, so recording it changes no case seal. -/
theorem sealedRun_record (s : State) (c : Nat) (r : Ownership.Run) (ha : r.accepted = false)
    (x : Nat) : sealedRun (s.record c r) x = sealedRun s x := by
  by_cases hx : x = c
  · subst hx; simp [sealedRun, State.record, ha]
  · simp [sealedRun, State.record, hx]

theorem caseRuns_record (s : State) (c : Nat) (r : Ownership.Run) (ha : r.accepted = false)
    (x : Nat) : caseRuns (s.record c r) x =
      match sealedRun s x with
      | some q => [asSealed q]
      | none => if x = c then r :: s.runs x else s.runs x := by
  unfold caseRuns
  rw [sealedRun_record s c r ha x]
  rfl

/-- A run recorded after the case seal changes nothing the engine reads. -/
theorem late_record_invisible (s : State) (c : Nat) (r : Ownership.Run)
    (h : (sealedRun s c).isSome = true) (ha : r.accepted = false) :
    world (s.record c r) = world s := by
  have hsr : sealedRun (s.record c r) = sealedRun s := funext (sealedRun_record s c r ha)
  have : caseRuns (s.record c r) = caseRuns s := by
    funext x
    rw [caseRuns_record s c r ha x]
    by_cases hx : x = c
    · subst hx
      cases hs : sealedRun s x with
      | none => simp [hs] at h
      | some q => simp [caseRuns, hs]
    · cases hs : sealedRun s x <;> simp [caseRuns, hs, hx]
  simp only [world, this, hsr]
  rfl

/-- For an unfinished case the record is the record of Ownership.lean. -/
theorem record_world (s : State) (c : Nat) (r : Ownership.Run) (h : sealedRun s c = none)
    (ha : r.accepted = false) : world (s.record c r) = (world s).record c r := by
  have hsr : sealedRun (s.record c r) = sealedRun s := funext (sealedRun_record s c r ha)
  have : caseRuns (s.record c r) = fun x => if x = c then r :: caseRuns s x else caseRuns s x := by
    funext x
    rw [caseRuns_record s c r ha x]
    by_cases hx : x = c
    · subst hx; simp [caseRuns, h]
    · cases hs : sealedRun s x <;> simp [caseRuns, hs, hx]
  simp only [world, World.record, this, hsr]
  rfl

/-! ## Only an accepted run withdraws (A2, K3) -/

/-- A run with no acceptance withdraws nothing: no effect becomes an orphan when any case, at
any depth, records a run that is not accepted, done or not. -/
theorem unaccepted_orphans_nothing (s : State) (c : Nat) (r : Ownership.Run) (ha : r.accepted = false)
    (e : Nat) (h : Orphaned (s.record c r) e) : Orphaned s e := by
  cases hs : sealedRun s c with
  | some q =>
    have hw := late_record_invisible s c r (by simp [hs]) ha
    simpa only [Orphaned, hw] using h
  | none =>
    have hw := record_world s c r hs ha
    have hc : fix.completed r = false := by simp [fix, ha]
    simp only [Orphaned, hw] at h
    exact tree_hold fix (world s) c r hc e h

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
  fun h => hu (h.2.2 c hc (Asker.direct hd) hl).1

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
  obtain ⟨_, hn⟩ := h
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

/-- Maintenance deletes, from one unfinished case, the runs older than a completed run. -/
def State.prune (s : State) (c : Nat) (kept : List Ownership.Run) : State :=
  { s with runs := fun x => if x = c then kept else s.runs x }

theorem liveN_congr (w w' : World) (D D' : Nat → Nat → Bool) (hi : w'.ids = w.ids)
    (hb : ∀ c, w'.base c = w.base c) (hx : ∀ c, w'.cancelled c = w.cancelled c)
    (hD : ∀ p c, D' p c = D p c) (n : Nat) : ∀ c, liveN w' D' n c = liveN w D n c := by
  induction n with
  | zero => intro c; simp [liveN, hb]
  | succ n ih => intro c; simp [liveN, hb, hx, hi, ih, hD]

theorem head_append_cons (pre : List Ownership.Run) (d : Ownership.Run) (post : List Ownership.Run) :
    (pre ++ d :: post).head? = (pre ++ [d]).head? := by
  cases pre <;> rfl

/-- Deleting runs of a case that has no seal leaves it without one. -/
theorem sealedRun_prune (s : State) (c : Nat) (pre post : List Ownership.Run) (d : Ownership.Run)
    (hr : s.runs c = pre ++ d :: post) (hs : sealedRun s c = none) (x : Nat) :
    sealedRun (s.prune c (pre ++ [d])) x = sealedRun s x := by
  by_cases hx : x = c
  · subst hx
    rw [hs]
    simp only [sealedRun, hr, List.find?_eq_none] at hs
    simp only [sealedRun, State.prune, if_true, List.find?_eq_none]
    intro r hm
    exact hs r (by
      rcases List.mem_append.mp hm with h | h
      · exact List.mem_append.mpr (Or.inl h)
      · exact List.mem_append.mpr (Or.inr (by simp at h; simp [h])))
  · simp [sealedRun, State.prune, hx]

/-- What every relation reads of a case's runs: its owning runs and its latest run. -/
theorem prune_runs (s : State) (c : Nat) (pre post : List Ownership.Run) (d : Ownership.Run)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d = true) (hs : sealedRun s c = none)
    (x : Nat) :
    Ownership.owning fix (caseRuns (s.prune c (pre ++ [d])) x) = Ownership.owning fix (caseRuns s x) ∧
    (caseRuns (s.prune c (pre ++ [d])) x).head? = (caseRuns s x).head? := by
  have hsp := sealedRun_prune s c pre post d hr hs x
  unfold caseRuns
  rw [hsp]
  by_cases hx : x = c
  · subst hx
    simp only [hs, State.prune, if_true, hr]
    exact ⟨(older_runs_irrelevant fix pre post d hd).symm, (head_append_cons pre d post).symm⟩
  · cases hq : sealedRun s x <;> simp [State.prune, hx]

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

/-- Deleting the runs older than a completed run changes which cases exist, which are settled,
what each owns and which effects are orphans not at all. With `Undo.maintenance_keeps_cases`
for the undo order, which reads a stored table, maintenance changes no outcome. -/
theorem maintenance_invisible (s : State) (c : Nat) (pre post : List Ownership.Run) (d : Ownership.Run)
    (hr : s.runs c = pre ++ d :: post) (hd : fix.completed d = true) (hs : sealedRun s c = none) :
    let s' := s.prune c (pre ++ [d])
    (∀ x e, owned s' x e = owned s x e) ∧
    (∀ x, Cases s' x ↔ Cases s x) ∧
    (∀ x, Settled s' x ↔ Settled s x) ∧
    (∀ e, Orphaned s' e ↔ Orphaned s e) ∧
    (∀ x, Decided s' x ↔ Decided s x) := by
  intro s'
  have hp := prune_runs s c pre post d hr hd hs
  have hfin : ∀ x, (world s').finished x = (world s).finished x := fun x => by
    simp only [world, s', sealedRun_prune s c pre post d hr hs x]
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
    liveN_congr _ _ _ _ rfl (fun x => by simp only [World.base, hfin x]; rfl) (fun _ => rfl) hD
  have hset : ∀ n x, liveN (world s') (commitsChild (world s')) n x =
      liveN (world s) (commitsChild (world s)) n x :=
    liveN_congr _ _ _ _ rfl (fun x => by simp only [World.base, hfin x]; rfl) (fun _ => rfl) hC
  have hCases : ∀ x, Cases s' x ↔ Cases s x := by
    intro x
    simp only [Cases, Live, hlive]
  have hSettled : ∀ x, Settled s' x ↔ Settled s x := by
    intro x
    simp only [Settled, Ownership.Settled, Live, hset]
  refine ⟨hO, hCases, hSettled, ?_, ?_⟩
  · intro e
    simp only [Orphaned, Ownership.Orphaned, Live, hlive, hO]
    rfl
  · intro x
    simp only [Decided, hSettled, hN]

/-- Maintenance of a finished case: deleting any runs but the sealed one changes nothing the
engine reads. -/
theorem maintenance_finished_invisible (s : State) (c : Nat) (kept : List Ownership.Run)
    (q : Ownership.Run) (hs : sealedRun s c = some q)
    (hk : sealedRun (s.prune c kept) c = some q) : world (s.prune c kept) = world s := by
  have hsr : sealedRun (s.prune c kept) = sealedRun s := by
    funext x
    by_cases hx : x = c
    · subst hx; rw [hk, hs]
    · simp [sealedRun, State.prune, hx]
  have : caseRuns (s.prune c kept) = caseRuns s := by
    funext x
    unfold caseRuns
    rw [hsr]
    by_cases hx : x = c
    · subst hx; simp [hs]
    · cases hq : sealedRun s x <;> simp [State.prune, hx]
  simp only [world, this, hsr]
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

/-! ## The key is a lock (K5, F1) -/

/-- The state of an effect's newest outbox row. `open` is no row, or a newest row `released`. -/
inductive Outbox where
  | open | attempting | retryable | confirmed | failed | unknown
  deriving DecidableEq, Repr

def Outbox.isOpen : Outbox → Bool
  | .open => true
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

/-- `key_holders`, as `e` reads it: `f` holds the key against `e` from its first `attempting`
row on. A compensated effect has released it. An effect that gave up yields it to its reissue
alone. -/
def blocks (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool)
    (f e : Nat) : Bool :=
  !(st f).isOpen && !compensated st undoOf f && !yields st reissueOf valid f e

/-- `eligible`: wanted, not yet through the gate, and no effect of `es` holds its key against
it. -/
def eligible (adm : Nat → Bool) (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat) (e : Nat) : Bool :=
  adm e && (st e).isOpen &&
    es.all fun f => !(keyOf f == keyOf e && blocks st undoOf reissueOf valid f e)

/-- An effect with no declared undo is never compensated. -/
theorem no_undo_not_compensated (st : Nat → Outbox) (undoOf : Nat → Option Nat) (e : Nat)
    (h : undoOf e = none) : compensated st undoOf e = false := by
  simp [compensated, h]

/-- An effect is compensated exactly when its undo is confirmed: the two are one row. -/
theorem compensated_iff (st : Nat → Outbox) (undoOf : Nat → Option Nat) (e u : Nat)
    (h : undoOf e = some u) : compensated st undoOf e = true ↔ st u = .confirmed := by
  simp [compensated, h]

/-- A compensated effect has released its key to every effect. -/
theorem compensated_frees_key (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid : Nat → Bool) (f e : Nat) (h : compensated st undoOf f = true) :
    blocks st undoOf reissueOf valid f e = false := by
  simp [blocks, h]

/-- An effect that has been through the gate is never offered again, whether or not it still
holds its key. A failed or an unknown effect that gave its key to a reissue stays as it is. -/
theorem final_never_eligible (adm : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e : Nat) (h : (st e).isOpen = false) :
    eligible adm st undoOf reissueOf valid keyOf es e = false := by
  simp [eligible, h]

/-- One holder per key: an effect is offered only when no effect holds its key against it. -/
theorem eligible_key_free (adm : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e : Nat) (h : eligible adm st undoOf reissueOf valid keyOf es e = true)
    (f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) :
    blocks st undoOf reissueOf valid f e = false := by
  simp only [eligible, Bool.and_eq_true, List.all_eq_true] at h
  have := h.2 f hf
  simpa [hk] using this

/-- An effect that gave up holds its key against everything but its validly declared reissue. -/
theorem gave_up_blocks (st : Nat → Outbox) (undoOf reissueOf : Nat → Option Nat)
    (valid : Nat → Bool) (f e : Nat) (h : (st f).gaveUp = true)
    (hc : compensated st undoOf f = false) :
    blocks st undoOf reissueOf valid f e = !(reissueOf e == some f && valid e) := by
  unfold blocks yields
  cases hst : st f <;> simp [hst, Outbox.gaveUp, Outbox.isOpen, hc] at h ⊢

/-- A reissue releases the key to the reissue alone. An effect that is not the reissue of `f`
is never offered while `f` is past the gate and not compensated, whatever reissue of `f` is
declared. So no other version of the key takes the place of an `unknown` effect. -/
theorem not_reissue_blocked (adm : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (ho : (st f).isOpen = false)
    (hc : compensated st undoOf f = false) (hr : reissueOf e ≠ some f) :
    eligible adm st undoOf reissueOf valid keyOf es e = false := by
  have hb : blocks st undoOf reissueOf valid f e = true := by
    simp [blocks, yields, ho, hc, hr]
  cases h : eligible adm st undoOf reissueOf valid keyOf es e with
  | false => rfl
  | true =>
    have := eligible_key_free adm st undoOf reissueOf valid keyOf es e h f hf hk
    rw [hb] at this
    cases this

/-- Without a valid declaration of its reissue, an effect that gave up keeps its key. -/
theorem gave_up_keeps_key (adm : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (e f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) (hg : (st f).gaveUp = true)
    (hc : compensated st undoOf f = false) (hv : valid e = false) :
    eligible adm st undoOf reissueOf valid keyOf es e = false := by
  have hb : blocks st undoOf reissueOf valid f e = true := by
    rw [gave_up_blocks st undoOf reissueOf valid f e hg hc]
    simp [hv]
  cases h : eligible adm st undoOf reissueOf valid keyOf es e with
  | false => rfl
  | true =>
    have := eligible_key_free adm st undoOf reissueOf valid keyOf es e h f hf hk
    rw [hb] at this
    cases this

/-- The reissue of a failed or an unknown effect is offered when it is wanted, a valid run
declares it, it is not yet through the gate, and every other effect of its key is open,
compensated, or the effect it reissues, which gave up. -/
theorem reissue_eligible (adm : Nat → Bool) (st : Nat → Outbox)
    (undoOf reissueOf : Nat → Option Nat) (valid : Nat → Bool) (keyOf : Nat → Nat) (es : List Nat)
    (r : Nat) (ha : adm r = true) (hv : valid r = true) (ho : (st r).isOpen = true)
    (hfree : ∀ f ∈ es, keyOf f = keyOf r →
      (st f).isOpen = true ∨ compensated st undoOf f = true ∨
        ((st f).gaveUp = true ∧ reissueOf r = some f)) :
    eligible adm st undoOf reissueOf valid keyOf es r = true := by
  simp only [eligible, ha, ho, Bool.true_and, List.all_eq_true]
  intro f hf
  by_cases hk : keyOf f = keyOf r
  · rcases hfree f hf hk with h | h | ⟨h, hr⟩
    · simp [blocks, h]
    · simp [blocks, h]
    · simp [blocks, yields, h, hr, hv]
  · simp [hk]

/-! ## An undo is an effect (K5.4, K6) -/

/-- The retry recheck: the row the handler writes for a `retryable` effect. `adm` is what it
read for `wanted`. A `released` row leaves the effect open. -/
def retryRow (adm : Bool) : Outbox := if adm then .attempting else .open

/-- No request follows a clean refusal unless the effect is wanted at the retry recheck. -/
theorem retry_needs_admissible (adm : Bool) (h : retryRow adm = .attempting) : adm = true := by
  cases adm
  · simp [retryRow] at h
  · rfl

/-- A retry that is not wanted releases the effect, and a released effect is open: it may
pass the gate again. -/
theorem stale_retry_released (adm : Bool) (h : adm = false) : (retryRow adm).isOpen = true := by
  simp [retryRow, h, Outbox.isOpen]

/-- The `wanted` of an undo is `UndoAdmissible`, at its admission and at every retry recheck.
So the retry of an undo is released while a case that asked for its target, at any depth, and
still exists is undecided. -/
theorem undo_retry_waits (d : Declared) (s : State) (os : List Undo.Orphan)
    (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (ha : Asker d o.id c) (hl : Cases s c)
    (hu : ¬ Decided s c) (adm : Bool) (hadm : adm = true → UndoAdmissible d s os o) :
    retryRow adm = .open := by
  cases adm
  · rfl
  · exact absurd (hadm rfl) (no_undo_while_asker_undecided d s os o c hc ha hl hu)

/-- The retry of an undo is released while an orphan one case declared with its target is in
flight or was confirmed later. -/
theorem undo_retry_newest_first (d : Declared) (s : State) (os : List Undo.Orphan)
    (o n : Undo.Orphan) (hn : n ∈ os) (hne : n.id ≠ o.id) (hu : n.hasUndo = true)
    (hr : Undo.relTable (effectRows d) n.id o.id = true)
    (hl : n.confirmed = false ∨ n.later o = true)
    (adm : Bool) (hadm : adm = true → UndoAdmissible d s os o) : retryRow adm = .open := by
  cases adm
  · rfl
  · exact absurd (hadm rfl) (undo_newest_first d s os o n hn hne hu hr hl)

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
