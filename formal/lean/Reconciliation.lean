namespace MzAgents.Reconciliation

/-- Net already reflects posted debits. Holds and purchases share one
    signed counter. Coverage counts posted or irrevocably voided units. -/
def room (net covered used : Int) := net + covered - used

theorem admission (net held purchased covered need : Int) :
    held + purchased + need ≤ net + covered ↔
    need ≤ net - held - (purchased - covered) := by
  omega

/-- A shipment moves responsibility. An irrevocable void frees the
    remaining units. Ordinary inventory changes affect room once. -/
theorem transfer (net covered used shipped cancelled other : Int) :
    room (net - shipped + other) (covered + shipped + cancelled) used =
      room net covered used + cancelled + other := by
  unfold room
  omega

/-- Coverage and internal reversals must be disjoint. Double crediting
    one positive quantity overstates the remaining inventory. -/
theorem doubleCredit (net covered used n : Int) (pos : n > 0) :
    room (net - n) (covered + n) (used - n) > room net covered used := by
  unfold room
  omega

/-- If a purchase of n and a stock drop of n are all the reader sees,
    the drop might reflect that purchase or an independent sale. -/
theorem ambiguous (f : Int → Int → Int) (opening n : Int) (pos : n > 0) :
    ¬ (f (opening - n) n = opening - n ∧
       f (opening - n) n = opening - n - n) := by
  omega

/-- Coalescing closed postings preserves availability for every
    continuation that cannot replay an entry outside its original cut. -/
theorem compact (net used : Int) (closed tail : List Int) :
    room net (closed ++ tail).sum used =
      room net ([closed.sum] ++ tail).sum used := by
  simp [List.sum_append]

/-- A scalar total does not preserve the membership of an arbitrary key.
    A new request for key 0 must be suppressed only in the first history. -/
theorem replay (known : Nat → Nat → Bool) :
    ¬ (∀ (keys : List Nat) (k : Nat), known keys.length k = true ↔ k ∈ keys) := by
  intro valid
  have reused := (valid [0] 0).mpr (by simp)
  have fresh := (valid [1] 0).mp reused
  simp at fresh

/-- A certified contiguous prefix can reject replay with one boundary.
    Gaps below the boundary would discard real work. -/
theorem closedPrefix (seen : List Nat) (cut : Nat)
    (closed : ∀ k, k ∈ seen ↔ k ≤ cut) (k : Nat) :
    k ∉ seen ↔ cut < k := by
  simp [closed]

/-- Fix the complete observable trace, including all timestamps, tickets,
    local receipts and checkpoints. If delivery is hidden, the next seven
    units must be admitted in one world and withheld in the other. -/
theorem sameTrace {Trace State : Type} (trace : Trace)
    (resolve : Trace → State) (accept : State → Bool) :
    ¬ ((accept (resolve trace) = true ↔ (7 : Int) ≤ 8) ∧
       (accept (resolve trace) = true ↔ (7 : Int) ≤ 8 - 2)) := by
  simp

/-- In an exclusive pool the observed decrease credits only completed
    purchases. Coalescing restock hides exactly the smaller movement. -/
theorem exclusive (before held pending shipped added : Int)
    (ship : 0 ≤ shipped ∧ shipped ≤ pending) (restock : 0 ≤ added) :
    let after := before - shipped + added
    let remaining := pending - max 0 (before - after)
    remaining ≥ 0 ∧
    (after - held - (pending - shipped)) - (after - held - remaining) =
      min shipped added := by
  dsimp
  omega

/-- A fresh read covers the applied prefix. Overlapping purchases that
    already reached the source can only cause a temporary underestimate.
    Other writers' net movements are already included in the sample. -/
theorem sampled (net held charged covered overlap : Int)
    (valid : 0 ≤ covered ∧ covered ≤ charged)
    (during : 0 ≤ overlap ∧ overlap ≤ charged - covered) :
    let estimate := net - (held + charged - covered)
    let exactRoom := net - held - (charged - covered - overlap)
    0 ≤ charged - covered ∧ estimate ≤ exactRoom ∧
      exactRoom - estimate = overlap := by
  dsimp
  omega

/-- Successive accepted samples cover disjoint settlement intervals.
    Late proposals against the old sample key must lose OCC validation. -/
theorem advance (first middle last settled units : Int)
    (order : first ≤ middle ∧ middle ≤ last) :
    (if first < settled ∧ settled ≤ middle then units else 0) +
    (if middle < settled ∧ settled ≤ last then units else 0) =
    (if first < settled ∧ settled ≤ last then units else 0) := by
  split <;> split <;> split <;> omega

end MzAgents.Reconciliation
