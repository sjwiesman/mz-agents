namespace MzAgents.Admission

variable {Key : Type}

/-- A resource must have no unresolved operation at the final gate. -/
def eligible (valid accepted : Prop) (desired pending busy : Key → Prop) (k : Key) : Prop :=
  valid ∧ ¬busy k ∧ ((accepted ∧ desired k) ∨ pending k)

theorem narrow {valid accepted : Prop} {desired pending busy : Key → Prop} {k : Key}
    (waiting : ¬accepted) (h : eligible valid accepted desired pending busy k) :
    valid ∧ ¬busy k ∧ pending k := by
  exact ⟨h.1, h.2.1, h.2.2.resolve_left (fun p => waiting p.1)⟩

/-- No partial subset of the terminal answers can release the caller. -/
theorem all_terminal (waits terminal : Key → Prop) :
    (¬ ∃ k, waits k ∧ ¬terminal k) ↔ ∀ k, waits k → terminal k := by
  classical
  constructor
  · intro h k w
    exact Classical.byContradiction (fun missing => h ⟨k, w, missing⟩)
  · intro h absent
    exact Exists.elim absent (fun k pair => pair.2 (h k pair.1))

end MzAgents.Admission

namespace MzAgents.Cycle

/-- A single budget projection of the closed transaction order. A skipped
    reservation settles to zero. Conflict retries contribute no new charge. -/
inductive Usage (limit : Nat) : Nat → Prop where
  | empty : Usage limit 0
  | reserve {used quote} (before : Usage limit used) (fits : used + quote ≤ limit) :
      Usage limit (used + quote)
  | settle {other quote actual} (before : Usage limit (other + quote)) (bounded : actual ≤ quote) :
      Usage limit (other + actual)
  | expire {other actual} (before : Usage limit (other + actual)) : Usage limit other

theorem capacity {limit used : Nat} (history : Usage limit used) : used ≤ limit := by
  induction history <;> omega

/-- Project a history onto one surviving reservation. A reply is retained
    across any number of losing settlement proposals. -/
inductive Phase (α : Type) where
  | reserved
  | skipped
  | answered (reply : α)
  | settled (reply : α)

inductive Run {α : Type} : Phase α → List α → Prop where
  | start : Run .reserved []
  | skip {log} (ready : Run .reserved log) : Run .skipped log
  | send {log} (ready : Run .reserved log) (r : α) : Run (.answered r) (r :: log)
  | conflict {log r} (pending : Run (.answered r) log) : Run (.answered r) log
  | settle {log r} (pending : Run (.answered r) log) : Run (.settled r) log

def expected {α : Type} : Phase α → List α
  | .reserved | .skipped => []
  | .answered r | .settled r => [r]

theorem exact_reply {α : Type} {phase : Phase α} {log : List α}
    (history : Run phase log) : log = expected phase := by
  induction history <;> simp_all [expected]

end MzAgents.Cycle

namespace MzAgents.Life

structure Hold where
  owner : Nat
  target : Nat
  receipt : Nat
  since : Nat

inductive State where
  | absent
  | held (h : Hold)
  | permanent (h : Hold)

def transfer (s : State) (owner target now delay : Nat) (live : Bool) : State :=
  match s with
  | .held h =>
    if live ∧ owner = h.owner ∧ target = h.target ∧ h.since + delay ≤ now
    then .permanent h else s
  | _ => s

theorem exact (h h' : Hold) (owner target now delay : Nat) (live : Bool)
    (win : transfer (.held h) owner target now delay live = .permanent h') :
    h = h' ∧ live ∧ owner = h.owner ∧ target = h.target ∧ h.since + delay ≤ now := by
  simp only [transfer] at win
  split at win
  · rename_i ok
    exact ⟨by injection win, ok⟩
  · contradiction

def replace (s : State) (owner target receipt : Nat) : State :=
  match s with
  | .held h => if owner = h.owner then .held { h with target, receipt } else s
  | _ => s

theorem continuous (h : Hold) (target receipt : Nat) :
    replace (.held h) h.owner target receipt = .held ⟨h.owner, target, receipt, h.since⟩ := by
  simp [replace]

theorem permanent (h : Hold) (owner target receipt : Nat) :
    replace (.permanent h) owner target receipt = .permanent h := rfl

/-- Prefix replay pushes only the operation IDs earned by this command. -/
def push (owner : Nat) (stack : List Nat) (op : Nat × Nat) : List Nat :=
  if op.1 = owner then op.2 :: stack else stack

theorem ownedReverse (owner : Nat) (ops : List (Nat × Nat)) (stack : List Nat) :
    ops.foldl (push owner) stack =
      ((ops.filter fun op => op.1 == owner).map Prod.snd).reverse ++ stack := by
  induction ops generalizing stack with
  | nil => simp
  | cons op ops ih =>
    by_cases h : op.1 = owner <;> simp [ih, push, h]

/-- Other providers' refusals preserve the same negative witness until
    the next successful transition of the resource. -/
theorem stableRefusal (seen : List (Nat × Nat)) (request other : Nat × Nat)
    (known : request ∈ seen) : request ∈ other :: seen := by
  exact List.mem_cons_of_mem other known

end MzAgents.Life
