/-
Undo order under maintenance (K6 Compensate), in Lean 4 core (no Mathlib).

The `undo:` arm of `cases` orders the orphans "one case declared". As written, "one case
declared" is the view `effect_declarers`, a join of `intents` and `runs`, and maintenance
deletes rows of both. This file transcribes the arm, `effect_declarers` and `stale_runs`,
shows a maintenance pass that puts two undos in flight together, and proves that an order
read from a stored relation survives every maintenance step.

Check with:  lean Undo.lean   (silent on success)

`views/` is `src/mz_workflows/runtime/sql/views/`. One runtime, so versions are distinct.
-/
namespace MzAgents.Undo

/-! ## Rows -/

/-- One row of `runs` with its intents of kind `effect` (`i.ref`).
`sealer`: the run sealed a step or iteration (views/06_operations.sql:117-118).
`revisit`: the revisit guard keeps the run (views/06_operations.sql:119-125). It can hold only
for an effect whose action declares no undo, so it never holds for a run of this file's
counterexamples. -/
structure Run where
  id : Nat
  case : Nat
  version : Nat
  done : Bool
  effects : List Nat
  sealer : Bool := false
  revisit : Bool := false
  deriving DecidableEq

/-- One row of `orphaned` (views/02_cases.sql:286-294). `ts` is `at`, the stamp of its newest
outbox row. `hasUndo`: its action is in `undo_actions`. -/
structure Orphan where
  id : Nat
  ts : Nat
  confirmed : Bool
  hasUndo : Bool

/-- `n.at > o.at OR (n.at = o.at AND n.effect_id > o.effect_id)` (views/02_cases.sql:266). -/
def Orphan.later (n o : Orphan) : Bool :=
  decide (n.ts > o.ts) || (n.ts == o.ts && decide (n.id > o.id))

/-! ## The arm, for any relation between effects -/

/-- The `undo:` arm (views/02_cases.sql:253-266) for a relation `rel` between effect IDs: `o`
gets an undo case when it is confirmed with a declared undo, and no other related orphan
with a declared undo is unconfirmed or was confirmed later. -/
def undoCase (rel : Nat → Nat → Bool) (os : List Orphan) (o : Orphan) : Bool :=
  o.confirmed && o.hasUndo &&
    os.all fun n => n.id == o.id || !n.hasUndo || !rel n.id o.id || (n.confirmed && !n.later o)

/-- While a related orphan with a declared undo is in flight, or was confirmed later and is
still an orphan, `o` has no undo case. An orphan leaves `orphaned` when it is compensated or
owned again, so this is newest first, stated at one timestamp. -/
theorem older_waits (rel : Nat → Nat → Bool) (os : List Orphan) (o n : Orphan) (hn : n ∈ os)
    (hne : n.id ≠ o.id) (hu : n.hasUndo = true) (hr : rel n.id o.id = true)
    (hl : n.confirmed = false ∨ n.later o = true) : undoCase rel os o = false := by
  cases h : undoCase rel os o
  · rfl
  · simp only [undoCase, Bool.and_eq_true, List.all_eq_true] at h
    have a := h.2 n hn
    simp [hne, hu, hr] at a
    rcases hl with hl | hl
    · simp [hl] at a
    · simp [hl] at a

/-- Two related orphans never have undo cases together. Kernel `undo_one_at_a_time`, with
the relation explicit. -/
theorem one_at_a_time (rel : Nat → Nat → Bool) (os : List Orphan) (a b : Orphan)
    (ha : a ∈ os) (hb : b ∈ os) (hab : rel a.id b.id = true) (hba : rel b.id a.id = true)
    (ua : undoCase rel os a = true) (ub : undoCase rel os b = true) : a.id = b.id := by
  simp only [undoCase, Bool.and_eq_true, List.all_eq_true] at ua ub
  have x := ua.2 b hb
  have y := ub.2 a ha
  simp [hba, ub.1.2, Orphan.later] at x
  simp [hab, ua.1.2, Orphan.later] at y
  omega

/-- With no relation there is no order: every confirmed orphan with an undo has a case. -/
theorem no_relation_no_order (os : List Orphan) (o : Orphan) (hc : o.confirmed = true)
    (hu : o.hasUndo = true) : undoCase (fun _ _ => false) os o = true := by
  simp [undoCase, hc, hu]

/-! ## As written: `effect_declarers`, `stale_runs`, maintenance -/

/-- Two effects are related when one case declared both: the two `effect_declarers` joins of
the arm (views/02_cases.sql:261-263) over the view (views/02_cases.sql:208-212). It reads the
runs that are still there. -/
def relView (rs : List Run) (a b : Nat) : Bool :=
  rs.any fun r => r.effects.contains a &&
    rs.any fun r' => r'.case == r.case && r'.effects.contains b

/-- `stale_runs` (views/06_operations.sql:95-125), clause by clause. Effects stand for every
intent the third clause counts. -/
def stale (rs : List Run) (r : Run) : Bool :=
  let newer := fun (n : Run) => n.case == r.case && decide (n.version > r.version)
  let newerDone := rs.any fun n => newer n && n.done
  rs.any newer                                                     -- :98-100
  && (!r.done || newerDone)                                        -- :101-104
  && (newerDone                                                    -- :105-107
      || r.effects.all fun e => rs.any fun n => newer n && n.effects.contains e)  -- :108-116
  && !r.sealer                                                     -- :117-118
  && !r.revisit                                                    -- :119-125

/-- `DELETE FROM intents ...; DELETE FROM runs ...` (maintenance.sql:14-15). -/
def maintain (rs : List Run) : List Run := rs.filter fun r => !stale rs r

/-- A saga body booked a flight (effect 1, confirmed at 10) and a hotel (effect 2, confirmed
at 20) in run 1. Run 2 is done and omits both. -/
def saga : List Run :=
  [{ id := 1, case := 0, version := 1, done := true, effects := [1, 2] },
   { id := 2, case := 0, version := 2, done := true, effects := [] }]

def flight : Orphan := ⟨1, 10, true, true⟩
def hotel : Orphan := ⟨2, 20, true, true⟩

/-- Counterexample against the views as written (safety review, finding 5). Before the pass
only the hotel, confirmed last, has an undo case. The pass deletes run 1, the one row that
relates the two, and then both have one: the flight's undo is in flight before the hotel is
compensated. -/
theorem maintenance_loses_order :
    undoCase (relView saga) [flight, hotel] flight = false ∧
    undoCase (relView saga) [flight, hotel] hotel = true ∧
    maintain saga = [{ id := 2, case := 0, version := 2, done := true, effects := [] }] ∧
    undoCase (relView (maintain saga)) [flight, hotel] flight = true ∧
    undoCase (relView (maintain saga)) [flight, hotel] hotel = true ∧
    hotel.later flight = true := by
  decide

/-! ## Candidate fix: keep the linking runs -/

/-- `stale_runs` with one more guard: keep a run that declared an effect that is now an
orphan. -/
def staleKeep (os : List Orphan) (rs : List Run) (r : Run) : Bool :=
  stale rs r && !os.any fun o => r.effects.contains o.id

def maintainKeep (os : List Orphan) (rs : List Run) : List Run :=
  rs.filter fun r => !staleKeep os rs r

theorem any_filter (keep g : Run → Bool) (l : List Run)
    (h : ∀ r ∈ l, keep r = false → g r = false) : (l.filter keep).any g = l.any g := by
  induction l with
  | nil => rfl
  | cons r t ih =>
    have iht := ih (fun x hx => h x (by simp [hx]))
    cases hk : keep r
    · simp [List.filter, hk, iht, h r (by simp) hk]
    · simp [List.filter, hk, iht]

theorem all_congr (f g : Orphan → Bool) (l : List Orphan) (h : ∀ x ∈ l, f x = g x) :
    l.all f = l.all g := by
  induction l with
  | nil => rfl
  | cons x t ih =>
    simp [h x (by simp), ih (fun y hy => h y (by simp [hy]))]

/-- A deletion that spares every run naming a current orphan leaves the relation between
current orphans as it was. -/
theorem keep_preserves_rel (keep : Run → Bool) (rs : List Run) (os : List Orphan)
    (h : ∀ r ∈ rs, keep r = false → ∀ o ∈ os, r.effects.contains o.id = false)
    (a b : Orphan) (ha : a ∈ os) (hb : b ∈ os) :
    relView (rs.filter keep) a.id b.id = relView rs a.id b.id := by
  have inner : ∀ r : Run,
      ((rs.filter keep).any fun r' => r'.case == r.case && r'.effects.contains b.id) =
      (rs.any fun r' => r'.case == r.case && r'.effects.contains b.id) := by
    intro r
    apply any_filter
    intro x hx hk
    simp only [h x hx hk b hb, Bool.and_false]
  unfold relView
  simp only [inner]
  apply any_filter
  intro x hx hk
  simp only [h x hx hk a ha, Bool.false_and]

/-- So the guarded pass changes no undo case of the orphans that exist when it runs. -/
theorem keep_preserves_cases_now (rs : List Run) (os : List Orphan) (o : Orphan) (ho : o ∈ os) :
    undoCase (relView (maintainKeep os rs)) os o = undoCase (relView rs) os o := by
  have h : ∀ r ∈ rs, (!staleKeep os rs r) = false → ∀ x ∈ os, r.effects.contains x.id = false := by
    intro r _ hk x hx
    simp only [staleKeep, Bool.not_eq_false', Bool.and_eq_true, Bool.not_eq_true',
      List.any_eq_false] at hk
    simpa using hk.2 x hx
  unfold undoCase
  congr 1
  apply all_congr
  intro n hn
  have := keep_preserves_rel (fun r => !staleKeep os rs r) rs os h n o hn ho
  simp only [maintainKeep, this]

/-- Case 0 declared the flight and the hotel in run 1 and dropped both in run 2. Cases 1 and
2 declare one each, so neither is an orphan yet. -/
def shared : List Run :=
  [{ id := 1, case := 0, version := 1, done := true, effects := [1, 2] },
   { id := 2, case := 0, version := 2, done := true, effects := [] },
   { id := 3, case := 1, version := 1, done := true, effects := [1] },
   { id := 4, case := 2, version := 1, done := true, effects := [2] }]

/-- Cases 1 and 2 then drop theirs, and both effects are orphans. -/
def drops : List Run :=
  [{ id := 5, case := 1, version := 2, done := true, effects := [] },
   { id := 6, case := 2, version := 2, done := true, effects := [] }]

/-- Counterexample against the candidate. The guard looks at the orphans of the moment. An
effect another case still declares is no orphan, so the pass deletes run 1. When the other
cases drop the effects, nothing relates them, and both undos go together. With no pass in
between, the flight waits. -/
theorem keep_linking_runs_misses_shared_effects :
    undoCase (relView (maintainKeep [] shared ++ drops)) [flight, hotel] flight = true ∧
    undoCase (relView (maintainKeep [] shared ++ drops)) [flight, hotel] hotel = true ∧
    undoCase (relView (shared ++ drops)) [flight, hotel] flight = false := by
  decide

/-! ## The fix: store the relation -/

/-- The proposed table `effect_declarers (effect_id, workflow, case_id)`, replacing the view:
one row per effect a case ever declared. -/
abbrev Declared := List (Nat × Nat)

/-- The rows one run adds, in the transaction that records it. -/
def rowsOf (r : Run) : Declared := r.effects.map fun e => (e, r.case)

/-- The table after these runs were recorded. -/
def record (rs : List Run) : Declared := rs.flatMap rowsOf

/-- Two effects are related when the table has one case for both. -/
def relTable (t : Declared) (a b : Nat) : Bool :=
  t.any fun x => x.1 == a && t.any fun y => y.1 == b && y.2 == x.2

/-- The engine state the order depends on. -/
structure DB where
  runs : List Run
  declared : Declared

/-- A maintenance step: delete any set of runs, with their intents. The table is no run's
intent, so it stays. -/
def DB.delete (db : DB) (keep : Run → Bool) : DB := { db with runs := db.runs.filter keep }

/-- The fixed arm reads the table. -/
def undoCaseFix (db : DB) (os : List Orphan) (o : Orphan) : Bool :=
  undoCase (relTable db.declared) os o

theorem relTable_symm (t : Declared) (a b : Nat) (h : relTable t a b = true) :
    relTable t b a = true := by
  simp only [relTable, List.any_eq_true, Bool.and_eq_true, beq_iff_eq] at h ⊢
  obtain ⟨x, hx, hxa, y, hy, hyb, hyx⟩ := h
  exact ⟨y, hy, hyb, x, hx, hxa, hyx.symm⟩

/-- While no run has been deleted, the table relates exactly what the view relates. -/
theorem table_is_view (rs : List Run) (a b : Nat) :
    relTable (record rs) a b = relView rs a b := by
  have key : ∀ (c e : Nat), ((record rs).any fun y => y.1 == e && y.2 == c) =
      (rs.any fun r' => r'.case == c && r'.effects.contains e) := by
    intro c e
    rw [Bool.eq_iff_iff]
    simp only [record, rowsOf, List.any_eq_true, List.mem_flatMap, List.mem_map,
      Bool.and_eq_true, beq_iff_eq, List.contains_iff_mem]
    constructor
    · rintro ⟨y, ⟨r, hr, e', he', rfl⟩, h1, h2⟩
      exact ⟨r, hr, h2, by simpa using h1 ▸ he'⟩
    · rintro ⟨r, hr, h1, h2⟩
      exact ⟨(e, r.case), ⟨r, hr, e, h2, rfl⟩, rfl, h1⟩
  unfold relTable relView
  simp only [key]
  rw [Bool.eq_iff_iff]
  simp only [List.any_eq_true, Bool.and_eq_true, beq_iff_eq,
    List.contains_iff_mem, record, rowsOf, List.mem_flatMap, List.mem_map]
  constructor
  · rintro ⟨x, ⟨r, hr, e', he', rfl⟩, h1, h2⟩
    exact ⟨r, hr, by simpa using h1 ▸ he', h2⟩
  · rintro ⟨r, hr, h1, h2⟩
    exact ⟨(a, r.case), ⟨r, hr, a, h1, rfl⟩, rfl, h2⟩

/-- Recording more runs only adds relations: nothing recorded later unrelates two effects. -/
theorem record_grows (rs more : List Run) (a b : Nat) (h : relTable (record rs) a b = true) :
    relTable (record (rs ++ more)) a b = true := by
  simp only [relTable, record, List.flatMap_append, List.any_append, List.any_eq_true,
    Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq] at h ⊢
  obtain ⟨x, hx, hxa, y, hy, hyb, hyx⟩ := h
  exact Or.inl ⟨x, hx, hxa, Or.inl ⟨y, hy, hyb, hyx⟩⟩

/-- Any sequence of maintenance steps, each deleting any runs at all, changes no undo case. -/
theorem maintenance_keeps_cases (db : DB) (steps : List (Run → Bool)) (os : List Orphan)
    (o : Orphan) : undoCaseFix (steps.foldl DB.delete db) os o = undoCaseFix db os o := by
  induction steps generalizing db with
  | nil => rfl
  | cons k t ih => rw [List.foldl_cons, ih]; rfl

/-- Newest first across maintenance: an orphan the table relates to one that is in flight,
or was confirmed later and is still an orphan, has no undo case after any sequence of
maintenance steps. -/
theorem newest_first_across_maintenance (db : DB) (steps : List (Run → Bool))
    (os : List Orphan) (o n : Orphan) (hn : n ∈ os) (hne : n.id ≠ o.id)
    (hu : n.hasUndo = true) (hr : relTable db.declared n.id o.id = true)
    (hl : n.confirmed = false ∨ n.later o = true) :
    undoCaseFix (steps.foldl DB.delete db) os o = false := by
  rw [maintenance_keeps_cases]
  exact older_waits _ os o n hn hne hu hr hl

/-- And at most one of two related orphans has an undo case, after any such sequence. -/
theorem one_at_a_time_across_maintenance (db : DB) (steps : List (Run → Bool))
    (os : List Orphan) (a b : Orphan) (ha : a ∈ os) (hb : b ∈ os)
    (hab : relTable db.declared a.id b.id = true)
    (ua : undoCaseFix (steps.foldl DB.delete db) os a = true)
    (ub : undoCaseFix (steps.foldl DB.delete db) os b = true) : a.id = b.id := by
  rw [maintenance_keeps_cases] at ua ub
  exact one_at_a_time _ os a b ha hb hab (relTable_symm _ _ _ hab) ua ub

/-- The two counterexamples under the fix: after the pass that deleted the linking run, and
after the pass that ran while other cases still declared the effects, the flight waits for
the hotel. -/
theorem fix_keeps_order :
    undoCaseFix (DB.delete ⟨saga, record saga⟩ (fun r => !stale saga r)) [flight, hotel] flight
      = false ∧
    undoCaseFix ⟨maintainKeep [] shared ++ drops, record (shared ++ drops)⟩ [flight, hotel] flight
      = false ∧
    undoCaseFix ⟨maintainKeep [] shared ++ drops, record (shared ++ drops)⟩ [flight, hotel] hotel
      = true := by
  decide

end MzAgents.Undo
