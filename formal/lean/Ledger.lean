namespace MzAgents.Ledger

/-- What a condition reads from outstanding holds. A hold on the matching side
    counts in full. A hold on the other side counts for nothing. The high
    side has the positive holds and a positive multiplier reads it. -/
def assumed (weight : Nat → Int) : List (Nat × Int) → Int
  | [] => 0
  | (a, n) :: rest => (if (n < 0) = (weight a < 0) then weight a * n else 0) + assumed weight rest

/-- What the same holds contribute once each settles for its own amount. -/
def settled (weight : Nat → Int) : List (Nat × Int × Int) → Int
  | [] => 0
  | (a, _, x) :: rest => weight a * x + settled weight rest

/-- A settlement keeps the held amount, drops it or keeps a part of it. -/
def Within (n x : Int) : Prop := (0 ≤ x ∧ x ≤ n) ∨ (n ≤ x ∧ x ≤ 0)

theorem side (w n x : Int) (within : Within n x) :
    w * x ≤ if (n < 0) = (w < 0) then w * n else 0 := by
  by_cases hw : w < 0 <;> by_cases hn : n < 0 <;> simp only [hw, hn, if_true]
  · have hx : n ≤ x := by unfold Within at within; omega
    exact Int.mul_le_mul_of_nonpos_left (by omega) hx
  · have hx : 0 ≤ x := by unfold Within at within; omega
    simpa using Int.mul_nonpos_of_nonpos_of_nonneg (by omega) hx
  · have hx : x ≤ 0 := by unfold Within at within; omega
    simpa using Int.mul_nonpos_of_nonneg_of_nonpos (by omega) hx
  · have hx : x ≤ n := by unfold Within at within; omega
    exact Int.mul_le_mul_of_nonneg_left hx (by omega)

/-- A condition that passes stays true however the outstanding holds settle.
    The rest of the sum must stay fixed. A live price and a report above
    the estimate are both outside this promise. -/
theorem promise (weight : Nat → Int) (fixed : Int) (holds : List (Nat × Int × Int))
    (within : ∀ h ∈ holds, Within h.2.1 h.2.2)
    (passes : fixed + assumed weight (holds.map fun h => (h.1, h.2.1)) ≤ 0) :
    fixed + settled weight holds ≤ 0 := by
  have bound : settled weight holds ≤ assumed weight (holds.map fun h => (h.1, h.2.1)) := by
    clear passes
    induction holds with
    | nil => simp [settled, assumed]
    | cons h rest ih =>
      have one := side (weight h.1) h.2.1 h.2.2 (within h (by simp))
      have more := ih fun k hk => within k (by simp [hk])
      simp only [settled, assumed, List.map_cons]
      exact Int.add_le_add one more
  omega

/-- One round answers every request from the previous round's answers. -/
def rounds {α : Type} (answer : (Nat → α) → Nat → α) (guess : Nat → α) : Nat → Nat → α
  | 0 => guess
  | k + 1 => answer (rounds answer guess k)

/-- Each answer reads only the answers of earlier requests. -/
def Ordered {α : Type} (answer : (Nat → α) → Nat → α) : Prop :=
  ∀ f g i, (∀ j, j < i → f j = g j) → answer f i = answer g i

/-- After k rounds the first k answers are final, whatever the first guess.
    A cut with n requests settles in n rounds at the latest. -/
theorem converges {α : Type} (answer : (Nat → α) → Nat → α) (ordered : Ordered answer)
    (serial guess : Nat → α) (solves : ∀ i, serial i = answer serial i) :
    ∀ k i, i < k → rounds answer guess k i = serial i := by
  intro k
  induction k with
  | zero => intro i hi; omega
  | succ k ih =>
    intro i hi
    rw [solves i]
    exact ordered _ _ i fun j hj => ih j (by omega)

/-- There is one consistent set of answers, so round order cannot matter. -/
theorem unique {α : Type} (answer : (Nat → α) → Nat → α) (ordered : Ordered answer)
    (f g : Nat → α) (hf : ∀ i, f i = answer f i) (hg : ∀ i, g i = answer g i) : f = g := by
  funext i
  induction i using Nat.strongRecOn with
  | ind i ih => rw [hf i, hg i]; exact ordered f g i ih

/-- A take tests the high balance after earlier moves. Its pool stays within
    the limit when it goes ahead. -/
theorem take (used earlier units limit : Int) (passes : used + earlier + units - limit ≤ 0) :
    used + earlier + units ≤ limit := by
  omega

/-- A resize moves the difference and tests only that. An increase that fits
    leaves the whole target within the limit. A decrease never tests. -/
theorem resize (others old target price limit : Int)
    (passes : (others + old) * price + (target - old) * price ≤ limit) :
    (others + target) * price ≤ limit := by
  have same : (others + old) * price + (target - old) * price = (others + target) * price := by
    rw [← Int.add_mul]; congr 1; omega
  omega

/-- Making a hold permanent with the same target moves nothing. -/
theorem promote (target : Int) : target - target = 0 := Int.sub_self target

/-- What postings of (units, end) come to at time t. -/
def balance (t : Int) : List (Int × Int) → Int
  | [] => 0
  | (units, last) :: rest => (if t < last then units else 0) + balance t rest

theorem balance_append (t : Int) (xs ys : List (Int × Int)) :
    balance t (xs ++ ys) = balance t xs + balance t ys := by
  induction xs with
  | nil => simp [balance]
  | cons x xs ih => simp only [List.cons_append, balance, ih]; omega

theorem balance_reverse (t : Int) (xs : List (Int × Int)) :
    balance t (xs.map (fun x => (-x.1, x.2))) = -balance t xs := by
  induction xs with
  | nil => simp [balance]
  | cons x xs ih => simp only [List.map_cons, balance, ih]; split <;> omega

/-- A call with an unknown outcome posts what it would post if it had been done. If it turns out to
    have failed, posting the difference leaves what a failure would have posted, at any later time. -/
theorem correct (t : Int) (succeeded failed : List (Int × Int)) :
    balance t (succeeded ++ failed ++ succeeded.map (fun x => (-x.1, x.2))) = balance t failed := by
  simp only [balance_append, balance_reverse]; omega

end MzAgents.Ledger

namespace MzAgents.Ledger

/-- A key is published verbatim if every code point fits SQL text. -/
def publicKey (key : List Nat) : Option (List Nat) :=
  if 0 ∈ key then none else some key

theorem public_injective {a b published : List Nat}
    (left : publicKey a = some published) (right : publicKey b = some published) :
    a = b ∧ 0 ∉ published := by
  unfold publicKey at left right
  split at left
  · contradiction
  split at right
  · contradiction
  cases left
  cases right
  exact ⟨rfl, by assumption⟩

end MzAgents.Ledger
