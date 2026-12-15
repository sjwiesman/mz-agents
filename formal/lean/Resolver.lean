/- Transactions are in closed (epoch, ticket) order. A shortage can
   publish alternate ordinary writes but never changes either total. -/
namespace MzAgents.Resolver

structure Tx where
  epoch : Nat
  pin : Nat
  reads : List Nat
  writes : List Nat
  alternatives : List Nat
  subset : ∀ k ∈ alternatives, k ∈ writes
  once : List Nat
  lanes : List Nat
  amount : Nat → Int
  ceiling : Nat → Int
  checked : Nat → Prop
  fixed : Nat → Int
  price : Nat → Int

/-- Permanent writes require absence even at a later pin. -/
def bound (t : Tx) (k : Nat) := if k ∈ t.once then 0 else t.pin

def hold (t : Tx) (k : Nat) := if k ∈ t.lanes then t.fixed k else 0

def debit (t : Tx) (k : Nat) := if k ∈ t.lanes then t.amount k else 0

structure Image where
  version : Nat → Nat
  total : Nat → Int
  held : Nat → Int

inductive Verdict where
  | skip | deny | accept

open Verdict
open Classical

noncomputable def choose (t : Tx) (fresh fits : Prop) : Verdict :=
  if fresh then if fits then accept else if t.alternatives = [] then skip else deny else skip

noncomputable def verdict (s : Image) (t : Tx) : Verdict :=
  choose t (t.pin < t.epoch ∧ ∀ k ∈ t.reads ++ t.writes, s.version k ≤ bound t k)
    (∀ k ∈ t.lanes, t.checked k → (s.total k + t.amount k) * t.price k + s.held k + t.fixed k ≤ t.ceiling k)

def publish (s : Image) (t : Tx) : Image where
  version k := if k ∈ t.writes then max t.epoch (s.version k) else s.version k
  total k := s.total k + debit t k
  held k := s.held k + hold t k

def fallback (t : Tx) : Tx :=
  {t with writes := t.alternatives, alternatives := [], subset := by simp, lanes := []}

def applyVerdict (s : Image) (t : Tx) : Verdict → Image
  | skip => s
  | deny => publish s (fallback t)
  | accept => publish s t

noncomputable def run (s : Image) : List Tx → List Verdict
  | [] => []
  | t :: ts => verdict s t :: run (applyVerdict s t (verdict s t)) ts

/-- The relational decision inspects earlier surviving writes and sums
    only the admitted debits. The prior list stores newest writes first. -/
noncomputable def eligible (prior : List Tx) (t : Tx) : Verdict :=
  choose t (t.pin < t.epoch ∧
    ∀ k ∈ t.reads ++ t.writes, ∀ p ∈ prior, k ∈ p.writes → p.epoch ≤ bound t k)
    (∀ k ∈ t.lanes, t.checked k →
      ((prior.map (fun p => debit p k)).sum + t.amount k) * t.price k +
        (prior.map (fun p => hold p k)).sum + t.fixed k ≤ t.ceiling k)

def record (prior : List Tx) (t : Tx) : Verdict → List Tx
  | skip => prior
  | deny => fallback t :: prior
  | accept => t :: prior

noncomputable def resolve (prior : List Tx) : List Tx → List Verdict
  | [] => []
  | t :: ts => eligible prior t :: resolve (record prior t (eligible prior t)) ts

/-- Each round uses the guessed writes of all earlier candidates. -/
noncomputable def sweep (prior : List Tx) : List Tx → List Verdict → List Verdict
  | [], _ => []
  | t :: ts, guesses =>
    eligible prior t :: sweep (record prior t (guesses.headD skip)) ts guesses.tail

theorem unique (prior ts : List Tx) (guesses : List Verdict) :
    sweep prior ts guesses = guesses ↔ guesses = resolve prior ts := by
  induction ts generalizing prior guesses with
  | nil => simp [sweep, resolve, eq_comm]
  | cons t ts ih =>
    cases guesses with
    | nil => simp [sweep, resolve]
    | cons b bs =>
      simp only [sweep, resolve, List.cons.injEq, List.headD, List.tail_cons, ih]
      constructor
      · rintro ⟨rfl, h⟩
        exact ⟨rfl, h⟩
      · rintro ⟨rfl, h⟩
        exact ⟨rfl, h⟩

noncomputable def rounds (prior ts : List Tx) : Nat → List Verdict → List Verdict
  | 0, guesses => guesses
  | n+1, guesses => rounds prior ts n (sweep prior ts guesses)

theorem stable_head (prior : List Tx) (t : Tx) (ts : List Tx) (n : Nat) (bs : List Verdict) :
    let win := eligible prior t
    rounds prior (t :: ts) n (win :: bs) = win :: rounds (record prior t win) ts n bs := by
  induction n generalizing bs with
  | zero => rfl
  | succ n ih =>
    dsimp only
    rw [rounds, rounds, sweep]
    exact ih _

theorem sweep_length (ts prior : List Tx) (guesses : List Verdict) :
    (sweep prior ts guesses).length = ts.length := by
  induction ts generalizing prior guesses with
  | nil => rfl
  | cons t ts ih => simp [sweep, ih]

theorem converges (prior ts : List Tx) (guesses : List Verdict)
    (size : guesses.length = ts.length) :
    rounds prior ts ts.length guesses = resolve prior ts := by
  induction ts generalizing prior guesses with
  | nil => simp_all [rounds, resolve]
  | cons t ts ih =>
    cases guesses with
    | nil => simp at size
    | cons b bs =>
      rw [List.length_cons, rounds, sweep, stable_head, resolve]
      exact congrArg (List.cons _) (ih _ _ (sweep_length _ _ _))

def checkpoint : List Tx → Image
  | [] => ⟨fun _ => 0, fun _ => 0, fun _ => 0⟩
  | t :: ts => publish (checkpoint ts) t

theorem versions (prior : List Tx) (k pin : Nat) :
    (checkpoint prior).version k ≤ pin ↔
    ∀ p ∈ prior, k ∈ p.writes → p.epoch ≤ pin := by
  induction prior with
  | nil => simp [checkpoint]
  | cons t ts ih =>
    by_cases hw : k ∈ t.writes <;>
      simp only [checkpoint, publish, hw, List.forall_mem_cons, ih, if_true, if_false,
        Nat.max_le, true_implies, false_implies, true_and]

theorem totals (prior : List Tx) (k : Nat) :
    (checkpoint prior).total k = (prior.map (fun p => debit p k)).sum := by
  induction prior with
  | nil => simp [checkpoint]
  | cons t ts ih => simp [checkpoint, publish, ih, Int.add_comm]

theorem holds (prior : List Tx) (k : Nat) :
    (checkpoint prior).held k = (prior.map (fun p => hold p k)).sum := by
  induction prior with
  | nil => simp [checkpoint]
  | cons t ts ih => simp [checkpoint, publish, ih, Int.add_comm]

theorem serial (prior tail : List Tx) :
    run (checkpoint prior) tail = resolve prior tail := by
  induction tail generalizing prior with
  | nil => rfl
  | cons t ts ih =>
    have eq : verdict (checkpoint prior) t = eligible prior t := by
      simp only [verdict, eligible, versions, totals, holds]
    have image (v : Verdict) : applyVerdict (checkpoint prior) t v =
        checkpoint (record prior t v) := by cases v <;> rfl
    rw [run, resolve, eq, image, ih]

theorem denied (s : Image) (t : Tx) (k : Nat) :
    (applyVerdict s t deny).total k = s.total k ∧
    (applyVerdict s t deny).held k = s.held k := by
  simp [applyVerdict, publish, fallback, debit, hold]

theorem all_lanes (s : Image) (t : Tx) (win : verdict s t = accept) :
    ∀ k ∈ t.lanes, (publish s t).total k = s.total k + t.amount k ∧
      (publish s t).held k = s.held k + t.fixed k ∧
      (t.checked k → (publish s t).total k * t.price k + (publish s t).held k ≤ t.ceiling k) := by
  unfold verdict choose at win
  split at win
  case isFalse => contradiction
  split at win
  · rename_i h
    intro k hk
    simp [publish, debit, hold, hk]
    simpa only [Int.add_assoc] using h k hk
  · split at win <;> contradiction

theorem finality (s : Image) (xs ys : List Tx) :
    (run s (xs ++ ys)).take xs.length = run s xs := by
  induction xs generalizing s with
  | nil => simp [run]
  | cons t ts ih => simp [run, ih]

end MzAgents.Resolver
