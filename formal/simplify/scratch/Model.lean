/-
The static rules of the model of MODEL.md in this directory, in Lean 4 core (no Mathlib).

One state at one timestamp. The derived relations are defined here once, over the definitions
of Ownership.lean, Undo.lean, Conflict.lean and Recursion.lean in formal/lean, and every
theorem holds for every state. The dynamic rules (record, settle, the gate's steps and
recovery) are in Model.tla.

Check with:  ./lean-check.sh   (compiles the five record files, then this one, silent on success)

What this file defines over the record files:
* `caseRuns`: a finished case is its sealed run, and the seal is its acceptance.
* `versions`, `base`, `tableOwns`: ownership as the declared table read from the base, equal
  to the ownership of the record files (`own_table`).
* `SameStored`: what the engine stores of the runs. Every relation is a function of it.
* `Decided`, `Asker`, `UndoAdmissible`: an undo waits for every case that asked for its
  target, itself or through a child.
* `wants`, `pool`: a conflict counts what each case wants for a key.
* `blocks`, `eligible`: the key as a lock that a failed or an unknown effect yields to its
  reissue and to no other effect.
* `admit`: the one admission step, for a first attempt and for a retry, of an effect and of
  an undo.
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
`sealed c`: the run the case seal of `c` names.
`pastGate e`: the outbox has `e` attempting or confirmed. -/
structure State where
  ids : List Nat
  runs : Nat → List Ownership.Run
  root : Nat → Bool
  sealed : Nat → Option Ownership.Run
  cancelled : Nat → Bool
  pastGate : Nat → Bool

/-- A case seal is the acceptance of its run, and the reads of a finished case are not live. -/
def asSealed (r : Ownership.Run) : Ownership.Run := { r with accepted := true, rolledBack := false }

/-- `case_runs`: the runs the engine reads. A finished case shows its sealed run and no other. -/
def caseRuns (s : State) (c : Nat) : List Ownership.Run :=
  match s.sealed c with
  | some r => [asSealed r]
  | none => s.runs c

/-- The state as the record files read it. Every relation below is the fixed rule of
Ownership.lean over this world. -/
def world (s : State) : World where
  ids := s.ids
  runs := caseRuns s
  root := s.root
  finished := fun c => (s.sealed c).isSome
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

/-! ## A finished case is its sealed run -/

theorem asSealed_names (r : Ownership.Run) (e : Nat) : (asSealed r).names e = r.names e := rfl

theorem asSealed_completed (r : Ownership.Run) (h : r.isDone = true) : fix.completed (asSealed r) = true := by
  simp only [fix, asSealed, Ownership.Run.isDone] at h ⊢
  simp [h]

/-- The owning run of a finished case is its sealed run, and no other. -/
theorem sealed_owning (s : State) (c : Nat) (r : Ownership.Run) (hs : s.sealed c = some r)
    (hd : r.isDone = true) : Ownership.owning fix (caseRuns s c) = [asSealed r] := by
  simp [caseRuns, hs, Ownership.owning, asSealed_completed r hd]

/-- A finished case owns exactly what its sealed run names. -/
theorem sealed_owns (s : State) (c : Nat) (r : Ownership.Run) (hs : s.sealed c = some r)
    (hd : r.isDone = true) (e : Nat) : owned s c e = r.names e := by
  simp [owned, ownRel, owns, ownAny, world, sealed_owning s c r hs hd, asSealed_names]

/-- No effect of a sealed run is an orphan, whatever was recorded after the seal. -/
theorem sealed_effect_not_orphan (s : State) (c : Nat) (r : Ownership.Run) (hc : c ∈ s.ids)
    (hs : s.sealed c = some r) (hd : r.isDone = true) (hx : s.cancelled c = false)
    (e : Nat) (he : r.names e = true) : ¬ Orphaned s e := by
  rintro ⟨_, h⟩
  have hl : Live (world s) (childRel fix (world s)) c :=
    ⟨0, by simp [liveN, World.base, world, hx, hs]⟩
  have := h c hc hl
  have ho : ownRel fix (world s) c e = r.names e := sealed_owns s c r hs hd e
  rw [ho, he] at this
  cases this

/-- A finished case exists whatever its parent declares, and whatever its parent records
after: the case seal is a root. With `sealed_owns`, a parent that drops a finished child
withdraws nothing of it. -/
theorem finished_exists (s : State) (c : Nat) (r : Ownership.Run) (hs : s.sealed c = some r)
    (hx : s.cancelled c = false) : Cases s c :=
  ⟨0, by simp [liveN, World.base, world, hx, hs]⟩

/-- Case `c` records one more run. -/
def State.record (s : State) (c : Nat) (r : Ownership.Run) : State :=
  { s with runs := fun x => if x = c then r :: s.runs x else s.runs x }

/-- A run recorded after the case seal changes nothing the engine reads. -/
theorem late_record_invisible (s : State) (c : Nat) (r : Ownership.Run) (h : (s.sealed c).isSome = true) :
    world (s.record c r) = world s := by
  have : caseRuns (s.record c r) = caseRuns s := by
    funext x
    by_cases hx : x = c
    · subst hx
      cases hs : s.sealed x with
      | none => simp [hs] at h
      | some q => simp [caseRuns, State.record, hs]
    · cases hs : s.sealed x <;> simp [caseRuns, State.record, hs, hx]
  simp only [world, this]
  rfl

/-- For an unfinished case the record is the record of Ownership.lean. -/
theorem record_world (s : State) (c : Nat) (r : Ownership.Run) (h : s.sealed c = none) :
    world (s.record c r) = (world s).record c r := by
  have : caseRuns (s.record c r) = fun x => if x = c then r :: caseRuns s x else caseRuns s x := by
    funext x
    by_cases hx : x = c
    · subst hx; simp [caseRuns, State.record, h]
    · cases hs : s.sealed x <;> simp [caseRuns, State.record, hs, hx]
  simp only [world, World.record, this]
  rfl

/-! ## Only an acceptance withdraws -/

/-- A run with no acceptance withdraws nothing: no effect becomes an orphan when any case, at
any depth, records a run that is not accepted, done or not. -/
theorem unaccepted_orphans_nothing (s : State) (c : Nat) (r : Ownership.Run) (ha : r.accepted = false)
    (e : Nat) (h : Orphaned (s.record c r) e) : Orphaned s e := by
  cases hs : s.sealed c with
  | some q =>
    have hw := late_record_invisible s c r (by simp [hs])
    simpa only [Orphaned, hw] using h
  | none =>
    have hw := record_world s c r hs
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

/-! ## The gate's ownership conjuncts -/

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

/-! ## Undo -/

/-- The effect rows of `declared`, without their versions: case `x.2` declared effect `x.1`. -/
abbrev Declarers := Undo.Declared
/-- The child rows of `declared`, without their versions: case `x.1` declared child `x.2`. -/
abbrev Parents := List (Nat × Nat)

/-- Every case that asked for effect `e`: it declared `e`, or it declared a child that asked. -/
inductive Asker (t : Declarers) (k : Parents) (e : Nat) : Nat → Prop
  | direct {c : Nat} : (e, c) ∈ t → Asker t k e c
  | parent {p c : Nat} : (p, c) ∈ k → Asker t k e c → Asker t k e p

/-- The undo of orphan `o` may be admitted: it is an orphan, it is next in the order among the
orphans one case declared with it, and every case that asked for it and still exists is
decided. -/
def UndoAdmissible (t : Declarers) (k : Parents) (s : State) (os : List Undo.Orphan)
    (o : Undo.Orphan) : Prop :=
  Orphaned s o.id ∧ Undo.undoCase (Undo.relTable t) os o = true ∧
    ∀ c ∈ s.ids, Asker t k o.id c → Cases s c → Decided s c

/-- No undo while a case that declared the target exists and is unsettled. -/
theorem no_undo_for_unsettled_declarer (t : Declarers) (k : Parents) (s : State)
    (os : List Undo.Orphan) (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (hd : (o.id, c) ∈ t)
    (hl : Cases s c) (hu : ¬ Settled s c) : ¬ UndoAdmissible t k s os o :=
  fun h => hu (h.2.2 c hc (Asker.direct hd) hl).1

/-- One level up: no undo while a parent of a declarer exists and is not decided.
The declarer need not exist any longer: an accepted run of the parent may have dropped it. -/
theorem no_undo_while_parent_redecides (t : Declarers) (k : Parents) (s : State)
    (os : List Undo.Orphan) (o : Undo.Orphan) (p c : Nat) (hp : p ∈ s.ids) (hk : (p, c) ∈ k)
    (hd : (o.id, c) ∈ t) (hl : Cases s p) (hu : ¬ Decided s p) : ¬ UndoAdmissible t k s os o :=
  fun h => hu (h.2.2 p hp (Asker.parent hk (Asker.direct hd)) hl)

/-- And at any depth: every case on a chain of child declarations down to a declarer. -/
theorem no_undo_while_asker_undecided (t : Declarers) (k : Parents) (s : State)
    (os : List Undo.Orphan) (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (ha : Asker t k o.id c)
    (hl : Cases s c) (hu : ¬ Decided s c) : ¬ UndoAdmissible t k s os o :=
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
theorem undo_newest_first (t : Declarers) (k : Parents) (s : State) (os : List Undo.Orphan)
    (o n : Undo.Orphan) (hn : n ∈ os) (hne : n.id ≠ o.id) (hu : n.hasUndo = true)
    (hr : Undo.relTable t n.id o.id = true) (hl : n.confirmed = false ∨ n.later o = true) :
    ¬ UndoAdmissible t k s os o := by
  intro h
  have := Undo.older_waits (Undo.relTable t) os o n hn hne hu hr hl
  rw [h.2.1] at this
  cases this

/-- At most one of two orphans one case declared may be undone at a time. -/
theorem undo_one_at_a_time (t : Declarers) (k : Parents) (s : State) (os : List Undo.Orphan)
    (a b : Undo.Orphan) (ha : a ∈ os) (hb : b ∈ os) (hab : Undo.relTable t a.id b.id = true)
    (ua : UndoAdmissible t k s os a) (ub : UndoAdmissible t k s os b) : a.id = b.id :=
  Undo.one_at_a_time _ os a b ha hb hab (Undo.relTable_symm _ _ _ hab) ua.2.1 ub.2.1

/-! ## Ownership is a stored table -/

/-- The declared table, for one case and one declaration `f`: the versions of the runs that
made it. Runs are newest first, so the version of a run is the number of runs up to it. -/
def versions (f : Ownership.Run → Bool) : List Ownership.Run → List Nat
  | [] => []
  | r :: rest => if f r then (rest.length + 1) :: versions f rest else versions f rest

/-- The base of a case: the version of its newest accepted run, 0 when it has none. -/
def base : List Ownership.Run → Nat
  | [] => 0
  | r :: rest => if fix.completed r then rest.length + 1 else base rest

/-- `owned`, as the engine computes it: the table has a row at or after the base. -/
def tableOwns (vs : List Nat) (b : Nat) : Bool := vs.any fun v => decide (b ≤ v)

theorem versions_le (f : Ownership.Run → Bool) (rs : List Ownership.Run) :
    ∀ v ∈ versions f rs, v ≤ rs.length := by
  induction rs with
  | nil => intro v hv; simp [versions] at hv
  | cons r rest ih =>
    intro v hv
    simp only [versions] at hv
    by_cases hf : f r = true
    · simp only [hf, if_true, List.mem_cons] at hv
      rcases hv with hv | hv
      · simp [hv]
      · have := ih v hv
        simp only [List.length_cons]
        omega
    · simp only [hf] at hv
      have := ih v hv
      simp only [List.length_cons]
      omega

theorem base_le (rs : List Ownership.Run) : base rs ≤ rs.length := by
  induction rs with
  | nil => simp [base]
  | cons r rest ih =>
    simp only [base, List.length_cons]
    split <;> omega

/-- A case owns a declaration exactly when the declared table has a row for it at or after
the base. So `owned` reads no run: the table and one number per case stand in for the runs
between the newest accepted run and the latest. -/
theorem own_table (f : Ownership.Run → Bool) (rs : List Ownership.Run) :
    ownAny fix f rs = tableOwns (versions f rs) (base rs) := by
  induction rs with
  | nil => simp [ownAny, Ownership.owning, versions, tableOwns]
  | cons r rest ih =>
    by_cases hc : fix.completed r = true
    · rw [Ownership.withdraw fix f r rest hc]
      have hno : tableOwns (versions f rest) (rest.length + 1) = false := by
        simp only [tableOwns, List.any_eq_false]
        intro v hv
        have := versions_le f rest v hv
        simp only [decide_eq_true_eq]
        omega
      by_cases hf : f r = true
      · simp [versions, base, hc, hf, tableOwns]
      · have hf' : f r = false := by simpa using hf
        simp [versions, base, hc, hf', hno]
    · have hc' : fix.completed r = false := by simpa using hc
      rw [Ownership.hold fix f r rest hc', ih]
      have hb := base_le rest
      by_cases hf : f r = true
      · have : decide (base rest ≤ rest.length + 1) = true := by
          simp only [decide_eq_true_eq]; omega
        simp [versions, base, hc', hf, tableOwns, this]
      · have hf' : f r = false := by simpa using hf
        simp [versions, base, hc', hf', tableOwns]

/-! ## Maintenance is a deletion that changes no relation -/

theorem liveN_congr (w w' : World) (D D' : Nat → Nat → Bool) (hi : w'.ids = w.ids)
    (hb : ∀ c, w'.base c = w.base c) (hx : ∀ c, w'.cancelled c = w.cancelled c)
    (hD : ∀ p c, D' p c = D p c) (n : Nat) : ∀ c, liveN w' D' n c = liveN w D n c := by
  induction n with
  | zero => intro c; simp [liveN, hb]
  | succ n ih => intro c; simp [liveN, hb, hx, hi, ih, hD]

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

theorem unheld_eq_head (f : Ownership.Run → Bool) (rs : List Ownership.Run) :
    unheld fix f rs = match rs.head? with | some n => !fix.heldNew n && f n | none => false := by
  cases rs <;> rfl

/-- The same case seals, cancellations and outbox, and other run rows. -/
def State.withRuns (s : State) (runs : Nat → List Ownership.Run) : State := { s with runs := runs }

/-- What the engine stores of the runs of each case: the latest run, the base, and the
declared table. -/
def SameStored (runs runs' : Nat → List Ownership.Run) : Prop :=
  ∀ c, (runs' c).head? = (runs c).head? ∧ base (runs' c) = base (runs c) ∧
    ∀ f, versions f (runs' c) = versions f (runs c)

/-- Every relation reads the latest run of each case, its base and the declared table, and
nothing else of the runs. So deleting any run that is not the latest of its case, with the
table and the acceptance rows kept, changes which cases exist, which are settled, what each
owns, which effects are orphans, which cases are decided and which effects may commit not at
all. -/
theorem maintenance_invisible (s : State) (runs' : Nat → List Ownership.Run)
    (h : SameStored s.runs runs') :
    let s' := s.withRuns runs'
    (∀ x e, owned s' x e = owned s x e) ∧
    (∀ x, Cases s' x ↔ Cases s x) ∧
    (∀ x, Settled s' x ↔ Settled s x) ∧
    (∀ e, Orphaned s' e ↔ Orphaned s e) ∧
    (∀ x, Decided s' x ↔ Decided s x) ∧
    (∀ e, Wanted s' e ↔ Wanted s e) := by
  intro s'
  have hhead : ∀ x, (caseRuns s' x).head? = (caseRuns s x).head? := by
    intro x
    cases hs : s.sealed x with
    | some q => simp [s', caseRuns, State.withRuns, hs]
    | none => simpa [s', caseRuns, State.withRuns, hs] using (h x).1
  have hown : ∀ (f : Ownership.Run → Bool) x,
      ownAny fix f ((world s').runs x) = ownAny fix f ((world s).runs x) := by
    intro f x
    simp only [world]
    cases hs : s.sealed x with
    | some q => simp [s', caseRuns, State.withRuns, hs]
    | none =>
      have h1 : caseRuns s' x = runs' x := by simp [s', caseRuns, State.withRuns, hs]
      have h2 : caseRuns s x = s.runs x := by simp [caseRuns, hs]
      rw [h1, h2, own_table, own_table, (h x).2.1, (h x).2.2 f]
  have hD : ∀ p x, childRel fix (world s') p x = childRel fix (world s) p x :=
    fun p x => hown _ p
  have hO : ∀ x e, ownRel fix (world s') x e = ownRel fix (world s) x e :=
    fun x e => hown _ x
  have hC : ∀ p x, commitsChild (world s') p x = commitsChild (world s) p x := by
    intro p x
    rw [commitsChild_eq_head, commitsChild_eq_head]
    simp only [world]
    rw [hhead p]
  have hN : ∀ x f, newest (world s') x f = newest (world s) x f := by
    intro x f
    rw [newest_eq_head, newest_eq_head]
    simp only [world]
    rw [hhead x]
  have hU : ∀ x f, unheld fix f ((world s').runs x) = unheld fix f ((world s).runs x) := by
    intro x f
    rw [unheld_eq_head, unheld_eq_head]
    simp only [world]
    rw [hhead x]
  have hlive : ∀ n x, liveN (world s') (childRel fix (world s')) n x =
      liveN (world s) (childRel fix (world s)) n x :=
    liveN_congr _ _ _ _ rfl (fun _ => rfl) (fun _ => rfl) hD
  have hset : ∀ n x, liveN (world s') (commitsChild (world s')) n x =
      liveN (world s) (commitsChild (world s)) n x :=
    liveN_congr _ _ _ _ rfl (fun _ => rfl) (fun _ => rfl) hC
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
    simp only [Decided, hSettled, hN]
  · intro e
    simp only [Wanted, GateOpen, ValidIntent, Unheld, Ownership.Settled, Live, hlive, hset, hN,
      hown, hU]
    rfl

/-! ## Conflicts: what each case wants for a key -/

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

/-! ## The key is a lock -/

inductive Outbox where
  | none | retryable | attempting | confirmed | failed | unknown | compensated
  deriving DecidableEq, Repr

/-- An open effect is known not to have run: it has no row, or its newest row is a clean
refusal with an attempt left. -/
def Outbox.isOpen : Outbox → Bool
  | .none | .retryable => true
  | _ => false

/-- A `failed` or an `unknown` effect has given up: it yields its key to its reissue. -/
def Outbox.gaveUp : Outbox → Bool
  | .failed | .unknown => true
  | _ => false

/-- `f` yields its key to `e`: `f` gave up and `e` is declared as the reissue of `f`. For an
`unknown` effect that declaration is the operator's choice. -/
def yields (st : Nat → Outbox) (reissueOf : Nat → Option Nat) (f e : Nat) : Bool :=
  (st f).gaveUp && reissueOf e == some f

/-- `f` holds the key against `e` from its first attempt on. A compensated effect has released
it. An effect that gave up yields it to its reissue alone. -/
def blocks (st : Nat → Outbox) (reissueOf : Nat → Option Nat) (f e : Nat) : Bool :=
  match st f with
  | .none | .retryable | .compensated => false
  | _ => !yields st reissueOf f e

/-- `eligible`, the one admission check: wanted (`adm`), open, and no effect of `es` holds its
key against it. -/
def eligible (adm : Nat → Bool) (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (keyOf : Nat → Nat) (es : List Nat) (e : Nat) : Bool :=
  adm e && (st e).isOpen &&
    es.all fun f => !(keyOf f == keyOf e && blocks st reissueOf f e)

/-- An effect that has been through the gate is never offered again, whether or not it still
holds its key. A failed or an unknown effect that gave its key to a reissue stays as it is. -/
theorem final_never_eligible (adm : Nat → Bool) (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (keyOf : Nat → Nat) (es : List Nat) (e : Nat) (h : (st e).isOpen = false) :
    eligible adm st reissueOf keyOf es e = false := by
  simp [eligible, h]

/-- An effect is offered only while a standing run wants it. This holds for a reissue too, so
an effect that gave up keeps its key until its reissue is wanted. -/
theorem eligible_needs_wanted (adm : Nat → Bool) (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (keyOf : Nat → Nat) (es : List Nat) (e : Nat) (h : adm e = false) :
    eligible adm st reissueOf keyOf es e = false := by
  simp [eligible, h]

/-- One holder per key: an effect is offered only when no effect holds its key against it. -/
theorem eligible_key_free (adm : Nat → Bool) (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (keyOf : Nat → Nat) (es : List Nat) (e : Nat)
    (h : eligible adm st reissueOf keyOf es e = true)
    (f : Nat) (hf : f ∈ es) (hk : keyOf f = keyOf e) : blocks st reissueOf f e = false := by
  simp only [eligible, Bool.and_eq_true, List.all_eq_true] at h
  have := h.2 f hf
  simpa [hk] using this

/-- An effect that gave up holds its key against everything but its reissue. -/
theorem gave_up_blocks (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (f e : Nat) (h : (st f).gaveUp = true) :
    blocks st reissueOf f e = !(reissueOf e == some f) := by
  unfold blocks yields
  cases hst : st f <;> simp [hst, Outbox.gaveUp] at h ⊢

/-- A reissue releases the key to the reissue alone. An effect that is not the reissue of `f`
is never offered while `f` is past the gate and not compensated, whatever reissue of `f` is
declared. So no other version of the key takes the place of an `unknown` effect. -/
theorem not_reissue_blocked (adm : Nat → Bool) (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (keyOf : Nat → Nat) (es : List Nat) (e f : Nat) (hf : f ∈ es)
    (hk : keyOf f = keyOf e) (ho : (st f).isOpen = false) (hc : st f ≠ .compensated)
    (hr : reissueOf e ≠ some f) : eligible adm st reissueOf keyOf es e = false := by
  have hb : blocks st reissueOf f e = true := by
    unfold blocks yields
    cases hst : st f <;> simp [hst, Outbox.isOpen, hr] at ho hc ⊢
  cases h : eligible adm st reissueOf keyOf es e with
  | false => rfl
  | true =>
    have := eligible_key_free adm st reissueOf keyOf es e h f hf hk
    rw [hb] at this
    cases this

/-- The reissue of a failed or an unknown effect is offered when it is wanted, it is open, and
every other effect of its key is open, compensated, or the effect it reissues, which gave
up. -/
theorem reissue_eligible (adm : Nat → Bool) (st : Nat → Outbox) (reissueOf : Nat → Option Nat)
    (keyOf : Nat → Nat) (es : List Nat) (r : Nat) (ha : adm r = true)
    (ho : (st r).isOpen = true)
    (hfree : ∀ f ∈ es, keyOf f = keyOf r →
      (st f).isOpen = true ∨ st f = .compensated ∨
        ((st f).gaveUp = true ∧ reissueOf r = some f)) :
    eligible adm st reissueOf keyOf es r = true := by
  simp only [eligible, ha, ho, Bool.true_and, List.all_eq_true]
  intro f hf
  by_cases hk : keyOf f = keyOf r
  · rcases hfree f hf hk with h | h | ⟨h, hr⟩
    · have : blocks st reissueOf f r = false := by
        unfold blocks
        cases hst : st f <;> simp [hst, Outbox.isOpen] at h ⊢
      simp [this]
    · simp [blocks, h]
    · simp [gave_up_blocks st reissueOf f r h, hr]
  · simp [hk]

/-! ## A retry is an admission, and an undo is an effect -/

/-- The row the handler leaves for an open effect: `attempting` when it read `eligible`, else
the row it found. The first attempt and every retry take this one step. -/
def admit (elig : Bool) (st : Outbox) : Outbox := if elig then .attempting else st

/-- No request follows a clean refusal unless the effect is eligible when the handler reads. -/
theorem retry_needs_eligible (elig : Bool) (h : admit elig .retryable = .attempting) :
    elig = true := by
  cases elig
  · simp [admit] at h
  · rfl

/-- A retry that is not eligible writes nothing. The effect stays open and does not hold its
key: it is known not to have run. -/
theorem stale_retry_stays_open (elig : Bool) (h : elig = false) :
    (admit elig .retryable).isOpen = true := by
  simp [admit, h, Outbox.isOpen]

/-- A clean refusal frees the key: a `retryable` effect blocks no effect. -/
theorem retryable_frees_key (st : Nat → Outbox) (reissueOf : Nat → Option Nat) (f e : Nat)
    (h : st f = .retryable) : blocks st reissueOf f e = false := by
  simp [blocks, h]

/-- What an undo's `eligible` reads for "wanted" is `UndoAdmissible`, at its first attempt and
at every retry. So the retry of an undo is not sent while a case that asked for its target, at
any depth, and still exists is undecided. -/
theorem undo_retry_waits (t : Declarers) (k : Parents) (s : State) (os : List Undo.Orphan)
    (o : Undo.Orphan) (c : Nat) (hc : c ∈ s.ids) (ha : Asker t k o.id c) (hl : Cases s c)
    (hu : ¬ Decided s c) (elig : Bool) (helig : elig = true → UndoAdmissible t k s os o) :
    admit elig .retryable = .retryable := by
  cases elig
  · rfl
  · exact absurd (helig rfl) (no_undo_while_asker_undecided t k s os o c hc ha hl hu)

/-- The retry of an undo is not sent while an orphan one case declared with its target is in
flight or was confirmed later. -/
theorem undo_retry_newest_first (t : Declarers) (k : Parents) (s : State) (os : List Undo.Orphan)
    (o n : Undo.Orphan) (hn : n ∈ os) (hne : n.id ≠ o.id) (hu : n.hasUndo = true)
    (hr : Undo.relTable t n.id o.id = true) (hl : n.confirmed = false ∨ n.later o = true)
    (elig : Bool) (helig : elig = true → UndoAdmissible t k s os o) :
    admit elig .retryable = .retryable := by
  cases elig
  · rfl
  · exact absurd (helig rfl) (undo_newest_first t k s os o n hn hne hu hr hl)

/-! ## Seals and the recursion of `cases`, restated from the record files -/

/-- A sealed scope stays sealed whatever rows follow. With one Settler handler per case a
scope has one `sealed` row, so its output is final too. -/
theorem seal_is_final (rows more : List Seal) (a : Seal) (h : sealState rows = some a)
    (hs : a.isSealed = true) : ∃ b, sealState (rows ++ more) = some b ∧ b.isSealed = true :=
  sealed_is_final rows more a h hs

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
