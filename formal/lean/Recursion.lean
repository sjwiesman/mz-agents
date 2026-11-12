/-
The recursion of the `cases` view (02_cases.sql), in Lean 4 core (no Mathlib).

`sourced`, `found` and `orphaned` are transcribed as one operator on sets of cases and effects.
The operator is not monotone. Without a stratification it can have no fixpoint, or two. With one
it has exactly one, and iteration from empty reaches it.
Check with:  lean Recursion.lean   (silent on success)
-/
namespace MzAgents.Recursion

/-- Everything the recursion reads that it does not define, at one timestamp. `C` is cases
(workflow, case ID) and `E` effect IDs. A set is its membership function, and `cs` and `es` list
the finitely many cases and effects the views range over.

* `base`: the case has a source outside the recursion: a case relation row, a `start` fact or a
  case seal (`finished`).
* `cancelled`: a `cancel` fact names it.
* `spawns p c`: `declarations` holds a child declaration of `p` naming `c`, or `c` is the hold
  check case of an effect `p` declares. `declarations` does not read `cases`.
* `declares c e`: `declarations` holds an effect declaration of `c` with ref `e`, held or not.
* `past e`: `effect_state` has `e` admitted, attempting or confirmed, compensating nothing and
  not retired.
* `handler e c`: `e` has no undo and `c` is the `revisit:` case of a case that declared `e`.
* `undo e c`: `e` is confirmed, its action has an undo, and `c` is its `undo:` case.
* `blocks n e`: the `NOT EXISTS` of the undo arm: `n` is another effect with an undo, declared
  by a case that declared `e`, not confirmed or confirmed later than `e`. -/
structure Inst (C E : Type) where
  cs : List C
  es : List E
  base : C → Bool
  cancelled : C → Bool
  spawns : C → C → Bool
  declares : C → E → Bool
  past : E → Bool
  handler : E → C → Bool
  undo : E → C → Bool
  blocks : E → E → Bool

/-- The three bindings of the `WITH MUTUALLY RECURSIVE`. -/
structure St (C E : Type) where
  sourced : C → Bool
  found : C → Bool
  orphaned : E → Bool

variable {C E : Type}

theorem St.eq_of {s t : St C E} (h1 : ∀ c, s.sourced c = t.sourced c)
    (h2 : ∀ c, s.found c = t.found c) (h3 : ∀ e, s.orphaned e = t.orphaned e) : s = t := by
  cases s; cases t
  simp only [St.mk.injEq]
  exact ⟨funext h1, funext h2, funext h3⟩

/-- `sourced`: a base source, a child or check of a found case, the handler case of an orphan,
or the undo case of an orphan no other orphan blocks. -/
def sourcedOf (I : Inst C E) (F : C → Bool) (O : E → Bool) (c : C) : Bool :=
  I.base c
  || I.cs.any (fun p => F p && I.spawns p c)
  || I.es.any (fun e => O e && I.handler e c)
  || I.es.any (fun e => O e && I.undo e c && !I.es.any (fun n => O n && I.blocks n e))

/-- `found`: sourced and not cancelled. -/
def foundOf (I : Inst C E) (S : C → Bool) (c : C) : Bool := S c && !I.cancelled c

/-- `orphaned`: past the gate, and no found case declares it. -/
def orphanedOf (I : Inst C E) (F : C → Bool) (e : E) : Bool :=
  I.past e && !I.cs.any (fun c => F c && I.declares c e)

/-- One iteration as Materialize runs it: the bindings are updated in order, each reading the
new value of the ones before it. -/
def step (I : Inst C E) (s : St C E) : St C E :=
  let S := sourcedOf I s.found s.orphaned
  let F := foundOf I S
  ⟨S, F, orphanedOf I F⟩

def empty : St C E := ⟨fun _ => false, fun _ => false, fun _ => false⟩

/-- Iteration from the empty bindings. The view's value is `iter I n` for the first `n` with
`iter I (n + 1) = iter I n`, if there is one. -/
def iter (I : Inst C E) : Nat → St C E
  | 0 => empty
  | n + 1 => step I (iter I n)

/-- A fixpoint: every binding equals its definition. Updating the bindings in order or all at
once gives the same fixpoints. -/
def IsFix (I : Inst C E) (s : St C E) : Prop := step I s = s

theorem IsFix.equations {I : Inst C E} {s : St C E} (h : IsFix I s) :
    s.sourced = sourcedOf I s.found s.orphaned ∧ s.found = foundOf I s.sourced ∧
      s.orphaned = orphanedOf I s.found := by
  have h1 : s.sourced = sourcedOf I s.found s.orphaned := (congrArg St.sourced h).symm
  have h2 : s.found = foundOf I (sourcedOf I s.found s.orphaned) := (congrArg St.found h).symm
  have h3 : s.orphaned = orphanedOf I (foundOf I (sourcedOf I s.found s.orphaned)) :=
    (congrArg St.orphaned h).symm
  refine ⟨h1, ?_, ?_⟩
  · rw [← h1] at h2; exact h2
  · rw [← h1] at h2; rw [← h1, ← h2] at h3; exact h3

/-- At any fixpoint an effect is an orphan exactly when it is past the gate and no found case
declares it. This is the definition read back. What needs proof is that a fixpoint exists, that
it is the only one, and that the iteration reaches it. -/
theorem IsFix.orphan_iff {I : Inst C E} {s : St C E} (h : IsFix I s) (e : E) :
    s.orphaned e = true ↔
      I.past e = true ∧ ∀ c ∈ I.cs, s.found c = true → I.declares c e = false := by
  have h3 := congrFun h.equations.2.2 e
  rw [h3]
  simp [orphanedOf]

/-! ## A revisit handler that declares its own orphan: no fixpoint -/

inductive LCase where
  | w | h
  deriving DecidableEq, Repr

inductive LEff where
  | r
  deriving DecidableEq, Repr

/-- Case `w` once declared effect `e`, which is past the gate, has no undo, and which `w` no
longer declares. `h` is `w`'s revisit case, and its run declares `e` again: the same action and
arguments give the same effect ID. -/
def loop : Inst LCase LEff where
  cs := [.w, .h]
  es := [.r]
  base := fun c => c == .w
  cancelled := fun _ => false
  spawns := fun _ _ => false
  declares := fun c _ => c == .h
  past := fun _ => true
  handler := fun _ c => c == .h
  undo := fun _ _ => false
  blocks := fun _ _ => false

/-- `e` is an orphan and the handler case is not yet sourced. -/
def loopA : St LCase LEff := ⟨fun c => c == .w, fun c => c == .w, fun _ => true⟩

/-- The handler case is found, so `e` is owned. -/
def loopB : St LCase LEff := ⟨fun _ => true, fun _ => true, fun _ => false⟩

theorem loop_first : step loop empty = loopA :=
  St.eq_of (fun c => by cases c <;> rfl) (fun c => by cases c <;> rfl) (fun e => by cases e; rfl)

theorem loop_AB : step loop loopA = loopB :=
  St.eq_of (fun c => by cases c <;> rfl) (fun c => by cases c <;> rfl) (fun e => by cases e; rfl)

theorem loop_BA : step loop loopB = loopA :=
  St.eq_of (fun c => by cases c <;> rfl) (fun c => by cases c <;> rfl) (fun e => by cases e; rfl)

theorem loop_ne : loopA ≠ loopB := fun h => by
  have := congrFun (congrArg St.orphaned h) .r
  simp [loopA, loopB] at this

/-- The iteration alternates between two states for ever. -/
theorem loop_iter (n : Nat) :
    iter loop (2 * n + 1) = loopA ∧ iter loop (2 * n + 2) = loopB := by
  induction n with
  | zero => exact ⟨loop_first, by show step loop (step loop empty) = _; rw [loop_first, loop_AB]⟩
  | succ k ih =>
    have h1 : iter loop (2 * (k + 1) + 1) = loopA := by
      show step loop (iter loop (2 * k + 2)) = _
      rw [ih.2, loop_BA]
    refine ⟨h1, ?_⟩
    show step loop (iter loop (2 * (k + 1) + 1)) = _
    rw [h1, loop_AB]

/-- There is nothing for the iteration to reach: the instance has no fixpoint at all. If `e` is an
orphan the handler case exists and owns it, and if it is not, nothing sources the handler. -/
theorem loop_no_fixpoint (s : St LCase LEff) : ¬ IsFix loop s := by
  intro h
  obtain ⟨h1, h2, h3⟩ := h.equations
  have hs := congrFun h1 .h
  have hf := congrFun h2 .h
  have ho := congrFun h3 .r
  simp [sourcedOf, loop] at hs
  simp [foundOf, loop] at hf
  simp [orphanedOf, loop] at ho
  rw [hs] at hf
  rw [hf] at ho
  cases hx : s.orphaned .r <;> simp [hx] at ho

/-- It never stops: no two consecutive iterates are equal. -/
theorem loop_never_converges (n : Nat) : iter loop (n + 1) ≠ iter loop n :=
  fun h => loop_no_fixpoint (iter loop n) h

/-- The operator is not monotone: growing the bindings shrinks `orphaned`. -/
theorem not_monotone :
    (∀ c, (empty : St LCase LEff).found c = true → loopA.found c = true) ∧
    (∀ e, (empty : St LCase LEff).orphaned e = true → loopA.orphaned e = true) ∧
    (step loop empty).orphaned .r = true ∧ (step loop loopA).orphaned .r = false := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro c h; simp [empty] at h
  · intro e h; simp [empty] at h
  · rw [loop_first]; rfl
  · rw [loop_AB]; rfl

/-! ## Two handlers that declare each other's orphan: two fixpoints, neither reached -/

inductive TCase where
  | w | h1 | h2
  deriving DecidableEq, Repr

inductive TEff where
  | e1 | e2
  deriving DecidableEq, Repr

/-- The handler case of `e1` declares `e2`, and that of `e2` declares `e1`. -/
def twin : Inst TCase TEff where
  cs := [.w, .h1, .h2]
  es := [.e1, .e2]
  base := fun c => c == .w
  cancelled := fun _ => false
  spawns := fun _ _ => false
  declares := fun c e => (c == .h1 && e == .e2) || (c == .h2 && e == .e1)
  past := fun _ => true
  handler := fun e c => (e == .e1 && c == .h1) || (e == .e2 && c == .h2)
  undo := fun _ _ => false
  blocks := fun _ _ => false

def twinFix1 : St TCase TEff :=
  ⟨fun c => c != .h2, fun c => c != .h2, fun e => e == .e1⟩

def twinFix2 : St TCase TEff :=
  ⟨fun c => c != .h1, fun c => c != .h1, fun e => e == .e2⟩

def twinA : St TCase TEff := ⟨fun c => c == .w, fun c => c == .w, fun _ => true⟩
def twinB : St TCase TEff := ⟨fun _ => true, fun _ => true, fun _ => false⟩

/-- Two different fixpoints, so no least one: in each, one effect is an orphan and the other is
owned by the first one's handler. -/
theorem twin_two_fixpoints : IsFix twin twinFix1 ∧ IsFix twin twinFix2 ∧ twinFix1 ≠ twinFix2 := by
  refine ⟨?_, ?_, ?_⟩
  · exact St.eq_of (fun c => by cases c <;> rfl) (fun c => by cases c <;> rfl)
      (fun e => by cases e <;> rfl)
  · exact St.eq_of (fun c => by cases c <;> rfl) (fun c => by cases c <;> rfl)
      (fun e => by cases e <;> rfl)
  · intro h
    have := congrFun (congrArg St.orphaned h) .e1
    simp [twinFix1, twinFix2] at this

/-- The iteration from empty reaches neither: it alternates between "both orphans" and "both
owned", and neither of those is a fixpoint. -/
theorem twin_oscillates :
    step twin empty = twinA ∧ step twin twinA = twinB ∧ step twin twinB = twinA ∧
      twinA ≠ twinB := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · exact St.eq_of (fun c => by cases c <;> rfl) (fun c => by cases c <;> rfl)
      (fun e => by cases e <;> rfl)
  · exact St.eq_of (fun c => by cases c <;> rfl) (fun c => by cases c <;> rfl)
      (fun e => by cases e <;> rfl)
  · exact St.eq_of (fun c => by cases c <;> rfl) (fun c => by cases c <;> rfl)
      (fun e => by cases e <;> rfl)
  · intro h
    have := congrFun (congrArg St.orphaned h) .e1
    simp [twinA, twinB] at this

/-! ## Convergence under a stratification -/

/-- A stratification: ranks for cases and effects under which every dependency of the recursion
points down, strictly so wherever the previous iteration is read.

* a child or check case ranks above its parent;
* a handler or undo case ranks above the orphan it is derived from, and an undo case above every
  effect that can block it;
* an effect that can be an orphan ranks at or above every case that declares it.

Together the last two say: no case that exists because `e` is an orphan, and no descendant of
one, declares `e` or anything `e`'s orphanhood was decided from. -/
structure Strat (I : Inst C E) (rc : C → Nat) (re : E → Nat) : Prop where
  spawn : ∀ p c, p ∈ I.cs → I.spawns p c = true → rc p < rc c
  handler : ∀ e c, e ∈ I.es → I.handler e c = true → re e < rc c
  undo : ∀ e c, e ∈ I.es → I.undo e c = true → re e < rc c
  blocks : ∀ n e c, n ∈ I.es → e ∈ I.es → I.blocks n e = true → I.undo e c = true → re n < rc c
  declares : ∀ c e, c ∈ I.cs → I.declares c e = true → I.past e = true → rc c ≤ re e

theorem any_congr {α : Type} (l : List α) (f g : α → Bool) (h : ∀ x ∈ l, f x = g x) :
    l.any f = l.any g := by
  induction l with
  | nil => rfl
  | cons a t ih =>
    simp only [List.any_cons]
    rw [h a (by simp), ih (fun x hx => h x (by simp [hx]))]

/-- Two states agree below rank `k`. -/
def Agree (rc : C → Nat) (re : E → Nat) (k : Nat) (s t : St C E) : Prop :=
  (∀ c, rc c < k → s.found c = t.found c) ∧ (∀ e, re e < k → s.orphaned e = t.orphaned e)

/-- `sourced` at a case of rank `k` or less reads the previous bindings only below rank `k`. -/
theorem sourcedOf_agree {I : Inst C E} {rc : C → Nat} {re : E → Nat} (hs : Strat I rc re)
    {k : Nat} {s t : St C E} (h : Agree rc re k s t) (c : C) (hc : rc c < k + 1) :
    sourcedOf I s.found s.orphaned c = sourcedOf I t.found t.orphaned c := by
  have hO : ∀ e ∈ I.es, (I.handler e c = true ∨ I.undo e c = true) →
      s.orphaned e = t.orphaned e := by
    intro e he hh
    apply h.2
    rcases hh with hh | hh
    · have := hs.handler e c he hh; omega
    · have := hs.undo e c he hh; omega
  have e1 : I.cs.any (fun p => s.found p && I.spawns p c)
      = I.cs.any (fun p => t.found p && I.spawns p c) := by
    apply any_congr
    intro p hp
    cases hsp : I.spawns p c with
    | false => simp
    | true =>
      have := hs.spawn p c hp hsp
      rw [h.1 p (by omega)]
  have e2 : I.es.any (fun e => s.orphaned e && I.handler e c)
      = I.es.any (fun e => t.orphaned e && I.handler e c) := by
    apply any_congr
    intro e he
    cases hh : I.handler e c with
    | false => simp
    | true => rw [hO e he (Or.inl hh)]
  have e3 : I.es.any (fun e => s.orphaned e && I.undo e c
        && !I.es.any (fun n => s.orphaned n && I.blocks n e))
      = I.es.any (fun e => t.orphaned e && I.undo e c
        && !I.es.any (fun n => t.orphaned n && I.blocks n e)) := by
    apply any_congr
    intro e he
    cases hu : I.undo e c with
    | false => simp
    | true =>
      rw [hO e he (Or.inr hu)]
      have : I.es.any (fun n => s.orphaned n && I.blocks n e)
          = I.es.any (fun n => t.orphaned n && I.blocks n e) := by
        apply any_congr
        intro n hn
        cases hb : I.blocks n e with
        | false => simp
        | true =>
          have := hs.blocks n e c hn he hb hu
          rw [h.2 n (by omega)]
      rw [this]
  simp only [sourcedOf, e1, e2, e3]

/-- One iteration extends agreement by one rank. -/
theorem step_agree {I : Inst C E} {rc : C → Nat} {re : E → Nat} (hs : Strat I rc re)
    {k : Nat} {s t : St C E} (h : Agree rc re k s t) :
    Agree rc re (k + 1) (step I s) (step I t) := by
  have hF : ∀ c, rc c < k + 1 → (step I s).found c = (step I t).found c := by
    intro c hc
    show foundOf I _ c = foundOf I _ c
    simp only [foundOf, sourcedOf_agree hs h c hc]
  refine ⟨hF, ?_⟩
  intro e he
  show orphanedOf I (step I s).found e = orphanedOf I (step I t).found e
  simp only [orphanedOf]
  cases hp : I.past e with
  | false => simp
  | true =>
    have : I.cs.any (fun c => (step I s).found c && I.declares c e)
        = I.cs.any (fun c => (step I t).found c && I.declares c e) := by
      apply any_congr
      intro c hc
      cases hd : I.declares c e with
      | false => simp
      | true =>
        have := hs.declares c e hc hd hp
        rw [hF c (by omega)]
    rw [this]

/-- `step` reads only `found` and `orphaned`. -/
theorem step_congr (I : Inst C E) {s t : St C E} (hf : ∀ c, s.found c = t.found c)
    (ho : ∀ e, s.orphaned e = t.orphaned e) : step I s = step I t := by
  have h1 : s.found = t.found := funext hf
  have h2 : s.orphaned = t.orphaned := funext ho
  simp only [step, h1, h2]

theorem agree_all {rc : C → Nat} {re : E → Nat} {N : Nat} (hc : ∀ c, rc c < N)
    (he : ∀ e, re e < N) {s t : St C E} (h : Agree rc re N s t) :
    (∀ c, s.found c = t.found c) ∧ (∀ e, s.orphaned e = t.orphaned e) :=
  ⟨fun c => h.1 c (hc c), fun e => h.2 e (he e)⟩

theorem iter_agree {I : Inst C E} {rc : C → Nat} {re : E → Nat} (hs : Strat I rc re) (k : Nat) :
    Agree rc re k (iter I k) (iter I (k + 1)) := by
  induction k with
  | zero => exact ⟨fun c h => by omega, fun e h => by omega⟩
  | succ j ih => exact step_agree hs ih

/-- Convergence. With every rank below `N`, the iteration from empty is at a fixpoint after
`N + 1` rounds. -/
theorem converges {I : Inst C E} {rc : C → Nat} {re : E → Nat} (hs : Strat I rc re) {N : Nat}
    (hc : ∀ c, rc c < N) (he : ∀ e, re e < N) : IsFix I (iter I (N + 1)) := by
  obtain ⟨hf, ho⟩ := agree_all hc he (iter_agree hs N)
  show step I (iter I (N + 1)) = step I (iter I N)
  exact (step_congr I hf ho).symm

/-- It stays there. -/
theorem stays {I : Inst C E} {rc : C → Nat} {re : E → Nat} (hs : Strat I rc re) {N : Nat}
    (hc : ∀ c, rc c < N) (he : ∀ e, re e < N) (m : Nat) :
    iter I (N + 1 + m) = iter I (N + 1) := by
  induction m with
  | zero => rfl
  | succ j ih =>
    show step I (iter I (N + 1 + j)) = _
    rw [ih]
    exact converges hs hc he

theorem fix_agree {I : Inst C E} {rc : C → Nat} {re : E → Nat} (hs : Strat I rc re)
    {s : St C E} (h : IsFix I s) (k : Nat) : Agree rc re k s (iter I k) := by
  induction k with
  | zero => exact ⟨fun c h => by omega, fun e h => by omega⟩
  | succ j ih =>
    have := step_agree hs ih
    rw [h] at this
    exact this

/-- Uniqueness. Every fixpoint is the one the iteration reaches, so the view has one value and
it does not depend on the order or the number of rounds. -/
theorem unique {I : Inst C E} {rc : C → Nat} {re : E → Nat} (hs : Strat I rc re) {N : Nat}
    (hc : ∀ c, rc c < N) (he : ∀ e, re e < N) {s : St C E} (h : IsFix I s) :
    s = iter I (N + 1) := by
  obtain ⟨hf, ho⟩ := agree_all hc he (fix_agree hs h N)
  have : step I s = step I (iter I N) := step_congr I hf ho
  rw [h] at this
  exact this

/-- What the paper may claim, under a stratification: the value of `cases` is the unique
fixpoint, and in it an effect is an orphan exactly when it is past the gate and no found case
declares it. -/
theorem orphan_exact {I : Inst C E} {rc : C → Nat} {re : E → Nat} (hs : Strat I rc re) {N : Nat}
    (hc : ∀ c, rc c < N) (he : ∀ e, re e < N) (e : E) :
    (iter I (N + 1)).orphaned e = true ↔
      I.past e = true ∧
        ∀ c ∈ I.cs, (iter I (N + 1)).found c = true → I.declares c e = false :=
  (converges hs hc he).orphan_iff e

/-- The looping instance has no stratification: the handler case would rank above its orphan
and at or below it. -/
theorem loop_not_stratified (rc : LCase → Nat) (re : LEff → Nat) : ¬ Strat loop rc re := by
  intro hs
  have h1 := hs.handler .r .h (by simp [loop]) rfl
  have h2 := hs.declares .h .r (by simp [loop]) rfl rfl
  omega

/-! ## A condition the code can check -/

/-- A sufficient condition in the engine's terms. `depth` bounds child nesting. `der` marks the
cases that can exist because of an orphan: handler and undo cases and everything they spawn. If
no such case declares an effect that can be an orphan, the recursion is stratified, with
ranks below `2 * D + 2`. -/
theorem strat_of_derived_clean (I : Inst C E) (depth : C → Nat) (D : Nat) (der : C → Bool)
    (hdepth : ∀ p c, p ∈ I.cs → I.spawns p c = true → depth p < depth c)
    (hD : ∀ c, depth c < D)
    (hh : ∀ e c, e ∈ I.es → I.handler e c = true → der c = true)
    (hu : ∀ e c, e ∈ I.es → I.undo e c = true → der c = true)
    (hclosed : ∀ p c, p ∈ I.cs → I.spawns p c = true → der p = true → der c = true)
    (hclean : ∀ c e, c ∈ I.cs → der c = true → I.declares c e = true → I.past e = false) :
    Strat I (fun c => if der c then D + 1 + depth c else depth c) (fun _ => D) ∧
      (∀ c, (if der c then D + 1 + depth c else depth c) < 2 * D + 2) := by
  refine ⟨⟨?_, ?_, ?_, ?_, ?_⟩, ?_⟩
  · intro p c hp hs
    have h1 := hdepth p c hp hs
    have h2 := hD p
    cases hdp : der p with
    | false => cases hdc : der c <;> simp <;> omega
    | true => simp [hclosed p c hp hs hdp]; omega
  · intro e c he h
    simp only [hh e c he h, if_true]; omega
  · intro e c he h
    simp only [hu e c he h, if_true]; omega
  · intro n e c _ he _ h
    simp only [hu e c he h, if_true]; omega
  · intro c e hc hd hp
    cases hdc : der c with
    | false => have := hD c; simp; omega
    | true => have := hclean c e hc hdc hd; simp [hp] at this
  · intro c
    have := hD c
    cases der c <;> simp <;> omega

/-- Under that condition the view converges within `2 * D + 3` rounds to its only fixpoint. -/
theorem converges_of_derived_clean (I : Inst C E) (depth : C → Nat) (D : Nat) (der : C → Bool)
    (hdepth : ∀ p c, p ∈ I.cs → I.spawns p c = true → depth p < depth c)
    (hD : ∀ c, depth c < D)
    (hh : ∀ e c, e ∈ I.es → I.handler e c = true → der c = true)
    (hu : ∀ e c, e ∈ I.es → I.undo e c = true → der c = true)
    (hclosed : ∀ p c, p ∈ I.cs → I.spawns p c = true → der p = true → der c = true)
    (hclean : ∀ c e, c ∈ I.cs → der c = true → I.declares c e = true → I.past e = false) :
    IsFix I (iter I (2 * D + 3)) ∧ ∀ s, IsFix I s → s = iter I (2 * D + 3) := by
  obtain ⟨hs, hb⟩ := strat_of_derived_clean I depth D der hdepth hD hh hu hclosed hclean
  have he : ∀ _ : E, D < 2 * D + 2 := fun _ => by omega
  exact ⟨converges hs hb he, fun s h => unique hs hb he h⟩

end MzAgents.Recursion
