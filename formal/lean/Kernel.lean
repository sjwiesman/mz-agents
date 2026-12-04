/-
Algebraic kernel claims of mz-workflows, in Lean 4 core (no Mathlib).

Each definition transcribes one SQL view over a list that stands for one case's rows.
Check with:  lean Kernel.lean   (silent on success)
-/
namespace MzAgents

/-! ## K3 Own, K4 Hold: `owning_runs` (02_cases.sql) -/

inductive Status where
  | done | pending | failed
  deriving DecidableEq, Repr

/-- One run of one case. `declares` is the effect IDs it declared outside sealed scopes. -/
structure Run where
  status : Status
  declares : List Nat
  deriving Repr

def Run.isDone (r : Run) : Bool := r.status == .done
def Run.names (r : Run) (e : Nat) : Bool := r.declares.contains e

/-- `owning_runs` for one case, runs listed newest first: the newest run, and while that one is
not done, every run since the newest done run, that one included. -/
def owning : List Run → List Run
  | [] => []
  | r :: rest => if r.isDone then [r] else r :: owning rest

/-- Some owning run, held ones included, names the effect: it is no orphan of this case. -/
def owned (e : Nat) (rs : List Run) : Bool := (owning rs).any (·.names e)

/-- A completed run withdraws what it omits. -/
theorem withdraw (e : Nat) (r : Run) (rs : List Run) (h : r.isDone = true) :
    owned e (r :: rs) = r.names e := by
  simp [owned, owning, h]

/-- Any other run holds it. -/
theorem hold (e : Nat) (r : Run) (rs : List Run) (h : r.isDone = false) :
    owned e (r :: rs) = (r.names e || owned e rs) := by
  simp [owned, owning, h]

/-- No sequence of suspended or failed runs turns an owned effect into an orphan. This is the
property T6 violated: a pending parent run recalled confirmed work. -/
theorem hold_keeps (e : Nat) (susp rs : List Run) (hs : ∀ r ∈ susp, r.isDone = false)
    (h : owned e rs = true) : owned e (susp ++ rs) = true := by
  induction susp with
  | nil => simpa using h
  | cons r t ih =>
    have hr : r.isDone = false := hs r (by simp)
    have ht : owned e (t ++ rs) = true := ih (fun x hx => hs x (by simp [hx]))
    simp [hold e r _ hr, ht]

/-- The specification of "the case decided against `e`": walking back from the newest run, no
run names `e` up to and including the newest completed run. -/
def decidedAgainst (e : Nat) : List Run → Bool
  | [] => true
  | r :: rest => !r.names e && (r.isDone || decidedAgainst e rest)

/-- Orphan detection is sound and complete for one case: the view calls `e` unowned exactly
when the case decided against it. -/
theorem orphan_iff (e : Nat) (rs : List Run) : owned e rs = !decidedAgainst e rs := by
  induction rs with
  | nil => simp [owned, owning, decidedAgainst]
  | cons r t ih =>
    cases hd : r.isDone
    · rw [hold e r t hd, ih]; simp [decidedAgainst, hd]
    · rw [withdraw e r t hd]; simp [decidedAgainst, hd]

/-- The rule before the fix: `latest_run`, the newest done or pending run, alone owns. -/
def latestRun : List Run → Option Run
  | [] => none
  | r :: rest => if r.status == .failed then latestRun rest else some r

def ownedOld (e : Nat) (rs : List Run) : Bool :=
  match latestRun rs with
  | some r => r.names e
  | none => false

/-- T6 re-found: under the old rule one pending run that omits effect 7 orphans it. -/
theorem t6_old_rule_withdraws_on_pending :
    ∃ (rs : List Run) (r : Run),
      r.isDone = false ∧ ownedOld 7 rs = true ∧ ownedOld 7 (r :: rs) = false :=
  ⟨[⟨.done, [7]⟩], ⟨.pending, []⟩, by decide⟩

/-- And the same history under K3 keeps it owned. -/
example : owned 7 [⟨.pending, []⟩, ⟨.done, [7]⟩] = true := by decide

/-! ## K7 Seal: `seal_state` (02_cases.sql) -/

inductive SealSt where
  | reserved | released | sealed
  deriving DecidableEq, Repr

structure Seal where
  state : SealSt
  ts : Nat
  run : Nat
  output : Nat
  deriving Repr

def Seal.isSealed (s : Seal) : Bool := s.state == .sealed
def Seal.rank (s : Seal) : Nat := if s.state == .reserved then 0 else 1

/-- `a` sorts strictly before `b` under
`ORDER BY state = 'sealed' DESC, at DESC, CASE state WHEN 'reserved' THEN 0 ELSE 1 END DESC, run_id DESC`. -/
def Seal.before (a b : Seal) : Bool :=
  if a.isSealed != b.isSealed then a.isSealed
  else if a.ts != b.ts then decide (a.ts > b.ts)
  else if a.rank != b.rank then decide (a.rank > b.rank)
  else decide (a.run > b.run)

def pick (acc : Option Seal) (r : Seal) : Option Seal :=
  match acc with
  | none => some r
  | some a => if r.before a then some r else some a

/-- `seal_state` for one (case, scope): the first row of the ordering, over rows in commit order. -/
def sealState (rows : List Seal) : Option Seal := rows.foldl pick none

theorem pick_keeps_sealed (a r : Seal) (h : a.isSealed = true) :
    ∃ b, pick (some a) r = some b ∧ b.isSealed = true := by
  unfold pick
  by_cases hb : r.before a = true
  · refine ⟨r, by simp [hb], ?_⟩
    unfold Seal.before at hb
    cases hr : r.isSealed
    · simp [hr, h] at hb
    · rfl
  · exact ⟨a, by simp [hb], h⟩

theorem foldl_keeps_sealed (l : List Seal) (a : Seal) (h : a.isSealed = true) :
    ∃ b, l.foldl pick (some a) = some b ∧ b.isSealed = true := by
  induction l generalizing a with
  | nil => exact ⟨a, rfl, h⟩
  | cons r t ih =>
    obtain ⟨b, hb, hs⟩ := pick_keeps_sealed a r h
    simp only [List.foldl_cons, hb]
    exact ih b hs

/-- A sealed scope stays sealed: no later row of any state, stamp or runtime unseals it. -/
theorem sealed_is_final (rows more : List Seal) (a : Seal)
    (h : sealState rows = some a) (hs : a.isSealed = true) :
    ∃ b, sealState (rows ++ more) = some b ∧ b.isSealed = true := by
  unfold sealState at *
  rw [List.foldl_append, h]
  exact foldl_keeps_sealed more a hs

/-- But the sealed *result* is not final under this ordering: a second `sealed` row with a later
stamp replaces the output a reader may already have seen. -/
theorem sealed_output_is_not_final :
    ∃ (rows more : List Seal),
      (sealState rows).map (·.output) = some 1 ∧
      (sealState rows).map (·.isSealed) = some true ∧
      (sealState (rows ++ more)).map (·.output) = some 2 :=
  ⟨[⟨.sealed, 10, 2, 1⟩], [⟨.sealed, 11, 1, 2⟩], by decide⟩

/-- First sealed row wins, in commit order: the alternative ordering. -/
def firstSealed (rows : List Seal) : Option Seal := rows.find? (·.isSealed)

/-- Under first-wins the whole row, output included, is final. -/
theorem first_sealed_is_final (rows more : List Seal) (s : Seal)
    (h : firstSealed rows = some s) : firstSealed (rows ++ more) = some s := by
  simp [firstSealed, List.find?_append] at *
  simp [h]

/-! ## K6 Compensate: undo order (the `undo:` arm of `cases`) -/

structure Orphan where
  id : Nat
  ts : Nat
  confirmed : Bool

/-- `n` was confirmed later than `o`, ties broken by effect ID. -/
def Orphan.later (n o : Orphan) : Bool := decide (n.ts > o.ts) || (n.ts == o.ts && decide (n.id > o.id))

/-- The `NOT EXISTS` of the undo arm, over the related orphans with a declared undo: `o` gets an
undo case only when every other one is confirmed and not later than it. -/
def undoable (os : List Orphan) (o : Orphan) : Bool :=
  o.confirmed && os.all (fun n => n.id == o.id || (n.confirmed && !n.later o))

/-- At most one related orphan is being undone at a time, so undos run one by one, newest first. -/
theorem undo_one_at_a_time (os : List Orphan) (o1 o2 : Orphan) (h1 : o1 ∈ os) (h2 : o2 ∈ os)
    (u1 : undoable os o1 = true) (u2 : undoable os o2 = true) : o1.id = o2.id := by
  simp only [undoable, Bool.and_eq_true, List.all_eq_true] at u1 u2
  have a := u1.2 o2 h2
  have b := u2.2 o1 h1
  simp [Orphan.later] at a b
  omega

/-- The one being undone is the newest confirmed. -/
theorem undo_is_newest (os : List Orphan) (o n : Orphan) (hn : n ∈ os) (hne : n.id ≠ o.id)
    (u : undoable os o = true) : n.later o = false := by
  simp only [undoable, Bool.and_eq_true, List.all_eq_true] at u
  have a := u.2 n hn
  simp [hne] at a
  simp [a.2]

end MzAgents
