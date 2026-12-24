/-
Reuse of recorded loop transitions, in Lean 4 core (no Mathlib).

A reactive loop's transition is deterministic in the values of the keys it reads: given the same index
and state, two worlds that agree on the keys one of them reads give the same result, read the same keys
and stop alike. A leaf records one transition: its index, its input state, every key it read with the
value it saw (`none` when absent), its output state and whether it stopped.

The incremental evaluation walks positions from 0. At each it reuses the recorded leaf when the leaf is
for that position and the current state and every dependency still holds, and runs the transition
otherwise. `incr_eq_cold` proves that it returns exactly the leaves a cold evaluation of the current
world returns, whatever the recorded leaves were, provided each was recorded from the transition under
some world. Validity comes from the recorded witnesses, never from trusting the recorded output.
-/
namespace MzAgents.Replay

set_option linter.unusedSectionVars false

/-- The value of every key, `none` for an absent one. -/
abbrev World (K V : Type) := K → Option V

/-- A loop's transition. `det` is the purity contract: what a transition returns, reads and whether it
stops depend on the world only through the keys it read. A nested loop's reads are among its
parent transition's reads, so they are covered too. -/
structure Loop (K V S : Type) where
  step : Nat → S → World K V → S
  reads : Nat → S → World K V → List K
  stops : Nat → S → World K V → Bool
  det : ∀ i s (w w' : World K V), (∀ k ∈ reads i s w, w k = w' k) →
    step i s w = step i s w' ∧ reads i s w = reads i s w' ∧ stops i s w = stops i s w'

structure Leaf (K V S : Type) where
  idx : Nat
  inp : S
  deps : List (K × Option V)
  out : S
  stop : Bool

variable {K V S : Type} [DecidableEq K] [DecidableEq V] [DecidableEq S]

/-- The leaf of transition `i` from state `s` under world `w`. -/
def record (L : Loop K V S) (i : Nat) (s : S) (w : World K V) : Leaf K V S :=
  ⟨i, s, (L.reads i s w).map (fun k => (k, w k)), L.step i s w, L.stops i s w⟩

/-- Every dependency of `l` has, in `w`, the value the transition saw. -/
def holds (w : World K V) (l : Leaf K V S) : Prop := ∀ p ∈ l.deps, w p.1 = p.2

def holdsB (w : World K V) (l : Leaf K V S) : Bool := l.deps.all (fun p => decide (w p.1 = p.2))

theorem holdsB_iff (w : World K V) (l : Leaf K V S) : holdsB w l = true ↔ holds w l := by
  simp [holdsB, holds, List.all_eq_true]

/-- One-step reuse: a leaf recorded under `w0` whose dependencies hold in `w` is the leaf the
transition records under `w`. -/
theorem reuse_eq (L : Loop K V S) (i : Nat) (s : S) (w0 w : World K V)
    (h : holds w (record L i s w0)) : record L i s w0 = record L i s w := by
  have agree : ∀ k ∈ L.reads i s w0, w0 k = w k := by
    intro k hk
    have := h (k, w0 k) (by simp [record]; exact ⟨k, hk, rfl, rfl⟩)
    exact this.symm
  obtain ⟨hstep, hreads, hstops⟩ := L.det i s w0 w agree
  have hdeps : (L.reads i s w0).map (fun k => (k, w0 k)) = (L.reads i s w).map (fun k => (k, w k)) := by
    rw [← hreads]
    apply List.map_congr_left
    intro k hk
    rw [agree k hk]
  simp [record, hstep, hstops, hdeps]

/-- An absent value is a dependency like any other: a key that appears breaks the leaf. -/
theorem absent_read_is_a_dependency (L : Loop K V S) (i : Nat) (s : S) (w w' : World K V) (k : K)
    (hk : k ∈ L.reads i s w) (habsent : w k = none) (happear : w' k ≠ none) :
    ¬ holds w' (record L i s w) := by
  intro h
  have := h (k, w k) (by simp [record]; exact ⟨k, hk, rfl, rfl⟩)
  exact happear (by simpa [habsent] using this)

/-- The cold evaluation from position `i` and state `s`, for at most `n` transitions, ending at the
first stop. -/
def cold (L : Loop K V S) (w : World K V) : Nat → Nat → S → List (Leaf K V S)
  | 0, _, _ => []
  | n + 1, i, s =>
    let l := record L i s w
    if l.stop then [l] else l :: cold L w n (i + 1) l.out

/-- The leaf to use at position `i` with state `s`: the recorded one when it is for this position and
state and still holds, otherwise a fresh run. -/
def pick (L : Loop K V S) (w : World K V) (old : Nat → Option (Leaf K V S)) (i : Nat) (s : S) :
    Leaf K V S :=
  match old i with
  | some l => if l.idx = i ∧ l.inp = s ∧ holdsB w l = true then l else record L i s w
  | none => record L i s w

/-- The incremental evaluation. -/
def incr (L : Loop K V S) (w : World K V) (old : Nat → Option (Leaf K V S)) :
    Nat → Nat → S → List (Leaf K V S)
  | 0, _, _ => []
  | n + 1, i, s =>
    let l := pick L w old i s
    if l.stop then [l] else l :: incr L w old n (i + 1) l.out

/-- Every recorded leaf is what the transition recorded at its position and state under some world. -/
def Recorded (L : Loop K V S) (old : Nat → Option (Leaf K V S)) : Prop :=
  ∀ i l, old i = some l → ∃ w0, l = record L l.idx l.inp w0

/-- Equal-state cutoff: whatever the recorded leaves, the leaf picked is the one a cold run records. -/
theorem pick_eq (L : Loop K V S) (w : World K V) (old : Nat → Option (Leaf K V S))
    (hold : Recorded L old) (i : Nat) (s : S) : pick L w old i s = record L i s w := by
  unfold pick
  split
  · rename_i l hl
    by_cases hc : l.idx = i ∧ l.inp = s ∧ holdsB w l = true
    · rw [if_pos hc]
      obtain ⟨hi, hs, hb⟩ := hc
      obtain ⟨w0, hw0⟩ := hold i l hl
      rw [hi, hs] at hw0
      rw [hw0] at hb ⊢
      exact reuse_eq L i s w0 w ((holdsB_iff w _).mp hb)
    · rw [if_neg hc]
  · rfl

/-- Replay equivalence: reusing valid recorded leaves gives exactly the cold evaluation, in leaves,
dependencies and stop. -/
theorem incr_eq_cold (L : Loop K V S) (w : World K V) (old : Nat → Option (Leaf K V S))
    (hold : Recorded L old) : ∀ n i s, incr L w old n i s = cold L w n i s := by
  intro n
  induction n with
  | zero => intro i s; rfl
  | succ n ih =>
    intro i s
    simp only [incr, cold, pick_eq L w old hold i s, ih]

/-- The empty prefix: with nothing recorded, the incremental evaluation is the cold one. -/
theorem incr_empty (L : Loop K V S) (w : World K V) (n i : Nat) (s : S) :
    incr L w (fun _ => none) n i s = cold L w n i s :=
  incr_eq_cold L w _ (by intro i l h; cases h) n i s

/-- Concatenation: a cold evaluation that has not stopped continues from its last state. -/
theorem cold_cons (L : Loop K V S) (w : World K V) (n i : Nat) (s : S)
    (h : (record L i s w).stop = false) :
    cold L w (n + 1) i s = record L i s w :: cold L w n (i + 1) (record L i s w).out := by
  simp [cold, h]

/-- Nested expansion: a leaf's dependencies with those of what it nests hold exactly when both do. -/
theorem holds_append (w : World K V) (l : Leaf K V S) (child : List (K × Option V)) :
    holds w { l with deps := l.deps ++ child } ↔ holds w l ∧ ∀ p ∈ child, w p.1 = p.2 := by
  simp [holds, List.mem_append, or_imp, forall_and]

end MzAgents.Replay

/-
How the SDK splits a loop into calls. A range of width 2^k runs its left half, then its right half from
the state the left one reached. The caller starts with step 0 and follows with ranges as wide as
everything before them. `range_eq` and `drive_eq` prove that this runs the same steps in the same
order as the plain loop, and returns the same state, position and stop.
-/
namespace MzAgents.Split

/-- Whether the loop stopped, the next position and the state there. -/
abbrev Reached (S : Type) := Bool × Nat × S

variable {S : Type}

/-- Continue unless the loop stopped. -/
def andThen (r : Reached S) (next : Nat → S → Reached S) : Reached S :=
  if r.1 then r else next r.2.1 r.2.2

def one (step : Nat → S → Bool × S) (i : Nat) (s : S) : Reached S :=
  ((step i s).1, i + 1, (step i s).2)

/-- The plain loop, for at most `n` steps. -/
def plain (step : Nat → S → Bool × S) : Nat → Nat → S → Reached S
  | 0, i, s => (false, i, s)
  | n + 1, i, s => andThen (one step i s) (plain step n)

/-- A call to a range of width `2 ^ k`. -/
def range (step : Nat → S → Bool × S) : Nat → Nat → S → Reached S
  | 0, i, s => one step i s
  | k + 1, i, s => andThen (range step k i s) (range step k)

/-- What the caller has after step 0 and `k` further ranges. -/
def drive (step : Nat → S → Bool × S) : Nat → S → Reached S
  | 0, s => range step 0 0 s
  | k + 1, s => andThen (drive step k s) (range step k)

theorem andThen_assoc (r : Reached S) (f g : Nat → S → Reached S) :
    andThen (andThen r f) g = andThen r (fun i s => andThen (f i s) g) := by
  unfold andThen
  by_cases h : r.1 = true <;> simp [h]

theorem plain_add (step : Nat → S → Bool × S) (m n : Nat) :
    ∀ i s, plain step (m + n) i s = andThen (plain step m i s) (plain step n) := by
  induction m with
  | zero => intro i s; simp [plain, andThen]
  | succ m ih =>
    intro i s
    have h : m + 1 + n = (m + n) + 1 := by omega
    rw [h]
    simp only [plain, andThen_assoc]
    congr 1
    funext j t
    exact ih j t

theorem plain_one (step : Nat → S → Bool × S) (i : Nat) (s : S) :
    plain step 1 i s = one step i s := by
  simp only [plain, andThen]
  by_cases h : (one step i s).1 = true
  · simp [h]
  · have h' : (one step i s).1 = false := by simpa using h
    simp only [h', Bool.false_eq_true, if_false]
    rw [← h']

theorem range_eq (step : Nat → S → Bool × S) (k : Nat) :
    range step k = plain step (2 ^ k) := by
  induction k with
  | zero => funext i s; exact (plain_one step i s).symm
  | succ k ih =>
    funext i s
    have h : 2 ^ (k + 1) = 2 ^ k + 2 ^ k := by omega
    rw [h, plain_add]
    simp only [range, ih]

theorem drive_eq (step : Nat → S → Bool × S) (k : Nat) (s : S) :
    drive step k s = plain step (2 ^ k) 0 s := by
  induction k with
  | zero => exact congrFun (congrFun (range_eq step 0) 0) s
  | succ k ih =>
    have h : 2 ^ (k + 1) = 2 ^ k + 2 ^ k := by omega
    rw [h, plain_add]
    simp only [drive, ih, range_eq]

/-- A part that did not stop ends at the sum of the widths, so the caller can use its position as the
next width and that width stays a power of two. -/
theorem plain_end (step : Nat → S → Bool × S) (n : Nat) :
    ∀ i s, (plain step n i s).1 = false → (plain step n i s).2.1 = i + n := by
  induction n with
  | zero => intro i s _; rfl
  | succ n ih =>
    intro i s
    simp only [plain, andThen]
    by_cases h : (one step i s).1 = true
    · simp [h]
    · have h' : (one step i s).1 = false := by simpa using h
      simp only [h', Bool.false_eq_true, if_false]
      intro stopped
      rw [ih _ _ stopped]
      simp only [one]
      omega

theorem next_width (step : Nat → S → Bool × S) (k : Nat) (s : S)
    (continues : (drive step k s).1 = false) : (drive step k s).2.1 = 2 ^ k := by
  rw [drive_eq] at continues ⊢
  simpa using plain_end step (2 ^ k) 0 s continues

end MzAgents.Split
