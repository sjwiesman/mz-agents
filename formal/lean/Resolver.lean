/- The input list is in closed (epoch, ticket) order. Each request has one
   amount and absolute debit ceiling per quota lane. Zero is the empty
   version. Timestamps are positive, so a strict pin excludes same-epoch
   predecessors on conflicting keys. -/
namespace MzAgents.Resolver

structure Tx where
  epoch : Nat
  pin : Nat
  reads : List Nat
  writes : List Nat
  lanes : List Nat
  amount : Nat → Nat
  ceiling : Nat → Nat

def debit (t : Tx) (k : Nat) := if k ∈ t.lanes then t.amount k else 0

structure Image where
  version : Nat → Nat
  total : Nat → Nat

def accept (s : Image) (t : Tx) : Prop :=
  t.pin < t.epoch ∧
  (∀ k ∈ t.reads ++ t.writes, s.version k ≤ t.pin) ∧
  (∀ k ∈ t.lanes, s.total k + t.amount k ≤ t.ceiling k)

def publish (s : Image) (t : Tx) : Image where
  version k := if k ∈ t.writes then max t.epoch (s.version k) else s.version k
  total k := s.total k + debit t k

open Classical in
noncomputable def run (s : Image) : List Tx → List Bool
  | [] => []
  | t :: ts => if accept s t then true :: run (publish s t) ts else false :: run s ts

/-- The relational rule quantifies over all earlier survivors. The list
    stores them newest first. Each lane charges the same set of winners. -/
def eligible (prior : List Tx) (t : Tx) : Prop :=
  t.pin < t.epoch ∧
  (∀ k ∈ t.reads ++ t.writes, ∀ p ∈ prior, k ∈ p.writes → p.epoch ≤ t.pin) ∧
  (∀ k ∈ t.lanes, (prior.map (fun p => debit p k)).sum + t.amount k ≤ t.ceiling k)

open Classical in
noncomputable def resolve (prior : List Tx) : List Tx → List Bool
  | [] => []
  | t :: ts => if eligible prior t then true :: resolve (t :: prior) ts
               else false :: resolve prior ts

open Classical in
/-- One synchronous round. The next verdict uses the previous round's
    choices for all predecessors, including candidates that may lose now.
    Missing guesses default to rejection. -/
noncomputable def sweep (prior : List Tx) : List Tx → List Bool → List Bool
  | [], _ => []
  | t :: ts, guesses =>
    let next := if guesses.headD false then t :: prior else prior
    (if eligible prior t then true else false) :: sweep next ts guesses.tail

/-- Every fixed point of the backwards dependency relation agrees with
    the serial choices. Conversely the serial choices are a fixed point. -/
theorem unique (prior ts : List Tx) (guesses : List Bool) :
    sweep prior ts guesses = guesses ↔ guesses = resolve prior ts := by
  induction ts generalizing prior guesses with
  | nil => simp [sweep, resolve, eq_comm]
  | cons t ts ih =>
    cases guesses with
    | nil => by_cases h : eligible prior t <;> simp [sweep, resolve, h]
    | cons b bs =>
      cases b <;> by_cases h : eligible prior t <;>
        simp [sweep, resolve, h, List.headD, ih]

noncomputable def rounds (prior ts : List Tx) : Nat → List Bool → List Bool
  | 0, guesses => guesses
  | n+1, guesses => rounds prior ts n (sweep prior ts guesses)

open Classical in
theorem stable_head (prior : List Tx) (t : Tx) (ts : List Tx) (n : Nat) (bs : List Bool) :
    let win := if eligible prior t then true else false
    let next := if win then t :: prior else prior
    rounds prior (t :: ts) n (win :: bs) = win :: rounds next ts n bs := by
  induction n generalizing bs with
  | zero => rfl
  | succ n ih =>
    dsimp only
    rw [rounds, rounds, sweep]
    exact ih _

theorem sweep_length (ts prior : List Tx) (guesses : List Bool) :
    (sweep prior ts guesses).length = ts.length := by
  induction ts generalizing prior guesses with
  | nil => rfl
  | cons t ts ih => simp [sweep, ih]

/-- Every round fixes another ticket, starting from arbitrary guesses
    of the correct length. -/
theorem converges (prior ts : List Tx) (guesses : List Bool)
    (size : guesses.length = ts.length) :
    rounds prior ts ts.length guesses = resolve prior ts := by
  induction ts generalizing prior guesses with
  | nil => simp_all [rounds, resolve]
  | cons t ts ih =>
    cases guesses with
    | nil => simp at size
    | cons b bs =>
      rw [List.length_cons, rounds, sweep, stable_head]
      by_cases h : eligible prior t <;> simp [resolve, h, ih _ _ (sweep_length _ _ _)]

def checkpoint : List Tx → Image
  | [] => ⟨fun _ => 0, fun _ => 0⟩
  | t :: ts => publish (checkpoint ts) t

theorem versions (prior : List Tx) (k pin : Nat) :
    (checkpoint prior).version k ≤ pin ↔
    ∀ p ∈ prior, k ∈ p.writes → p.epoch ≤ pin := by
  induction prior with
  | nil => simp [checkpoint]
  | cons t ts ih =>
    by_cases hw : k ∈ t.writes <;> simp [checkpoint, publish, hw, Nat.max_le, ih]

theorem totals (prior : List Tx) (k : Nat) :
    (checkpoint prior).total k = (prior.map (fun p => debit p k)).sum := by
  induction prior with
  | nil => simp [checkpoint]
  | cons t ts ih => simp [checkpoint, publish, ih, Nat.add_comm]

/-- A checkpoint suffices for every suffix, even with pins before the cut. -/
theorem serial (prior tail : List Tx) :
    run (checkpoint prior) tail = resolve prior tail := by
  induction tail generalizing prior with
  | nil => rfl
  | cons t ts ih =>
    have eq : accept (checkpoint prior) t ↔ eligible prior t := by
      simp only [accept, eligible, versions, totals]
    by_cases h : eligible prior t
    · rw [run, resolve, if_pos (eq.mpr h), if_pos h]
      exact congrArg (List.cons true) (ih (t :: prior))
    · simp [run, resolve, eq, h, ih]

theorem invisible (s : Image) (t : Tx) (ts : List Tx) (loss : ¬ accept s t) :
    run s (t :: ts) = false :: run s ts := by
  simp [run, loss]

theorem all_lanes (s : Image) (t : Tx) (win : accept s t) :
    ∀ k ∈ t.lanes, (publish s t).total k = s.total k + t.amount k ∧
      (publish s t).total k ≤ t.ceiling k := by
  intro k hk
  simp [publish, debit, hk, win.2.2 k hk]

theorem finality (s : Image) (xs ys : List Tx) :
    (run s (xs ++ ys)).take xs.length = run s xs := by
  induction xs generalizing s with
  | nil => simp [run]
  | cons t ts ih => by_cases h : accept s t <;> simp [run, h, ih]

end MzAgents.Resolver
