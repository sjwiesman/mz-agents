import Resolver
import Graph
import Loops
import Effects
import History
import Quota
import Capacity
import Reconciliation

namespace MzAgents.Resolver

/-- Resolving a closed suffix from any initial set of candidates produces
    the serial verdicts starting at the compacted image of prior winners. -/
theorem equivalent (prior tail : List Tx) (guesses : List Verdict)
    (size : guesses.length = tail.length) :
    rounds prior tail tail.length guesses = run (checkpoint prior) tail := by
  rw [converges prior tail guesses size, serial]

/-- Even a single occupied business key leaves the entire proposal inert. -/
theorem no_rebind (s : Image) (t : Tx) (k : Nat) (w : k ∈ t.writes)
    (permanent : k ∈ t.once) (occupied : 0 < s.version k) :
    applyVerdict s t (verdict s t) = s := by
  have stale : ¬ (t.pin < t.epoch ∧ ∀ i ∈ t.reads ++ t.writes, s.version i ≤ bound t i) := by
    intro h
    have v := h.2 k (List.mem_append_right _ w)
    simp [bound, permanent] at v
    omega
  unfold verdict choose
  rw [if_neg stale]
  rfl

/-- A successful group publishes every key at its ticket epoch. -/
theorem complete_group (s : Image) (t : Tx) (won : verdict s t = .accept) :
    ∀ k ∈ t.writes, (applyVerdict s t (verdict s t)).version k = t.epoch := by
  rw [won]
  unfold verdict choose at won
  split at won
  · rename_i fresh
    intro k hk
    have v := fresh.2 k (List.mem_append_right _ hk)
    have older : s.version k ≤ t.epoch := by
      unfold bound at v
      split at v <;> have := fresh.1 <;> omega
    simp [applyVerdict, publish, hk, Nat.max_eq_left older]
  · contradiction

/-- Every replacement carries the epoch of the pending admission. Once
    the decision advances, no other candidate for that version can win. -/
theorem stale_resolution (s : Image) (t : Tx) (k : Nat) (w : k ∈ t.writes)
    (advanced : t.pin < s.version k) :
    applyVerdict s t (verdict s t) = s := by
  have stale : ¬ (t.pin < t.epoch ∧ ∀ i ∈ t.reads ++ t.writes, s.version i ≤ bound t i) := by
    intro h
    have v := h.2 k (List.mem_append_right _ w)
    unfold bound at v
    split at v <;> omega
  unfold verdict choose
  rw [if_neg stale]
  rfl

end MzAgents.Resolver

namespace MzAgents.History

/-- At each exact physical row, whole-group deletion and a signed copy
    agree if every selected row occurs once. A replay violates this premise. -/
theorem retract_once (copies : Int) (selected : Bool) (present : selected → copies = 1) :
    copies + (if selected then -1 else 0) = (if selected then 0 else copies) := by
  cases selected <;> simp_all

end MzAgents.History

namespace MzAgents.Reconciliation

/-- A readable sample excludes any unsettled charge whose reservation
    precedes publication and whose debit could already be visible. -/
theorem clean (net held charged covered overlap : Int)
    (valid : 0 ≤ covered ∧ covered ≤ charged)
    (during : 0 ≤ overlap ∧ overlap ≤ charged - covered)
    (usable : overlap = 0) :
    net - (held + charged - covered) = net - held - (charged - covered - overlap) := by
  have h := sampled net held charged covered overlap valid during
  dsimp at h
  omega

end MzAgents.Reconciliation

namespace MzAgents.Capacity

/-- A transfer checks the gross requirement even when it also credits
    the very same partition. -/
theorem gross (units held need credit price limit : Int) :
    (units + (need - credit)) * price + held ≤ limit - credit * price ↔
      (units + need) * price + held ≤ limit := by
  rw [show units + (need - credit) = units + need - credit by omega, Int.sub_mul]
  omega

theorem unpriced (units : Int) : units * 1 = units := Int.mul_one units

/-- Both outcomes remove the original hold. Acceptance additionally
    installs the net live units at the current price. -/
theorem resolve_hold (units held n c entry price : Int) (accepted : Bool) :
    (units + (if accepted then n - c else 0)) * price +
        ((held + n * entry) + -(n * entry)) =
      units * price + held + (if accepted then (n - c) * price else 0) := by
  cases accepted <;> simp [Int.add_mul] <;> omega

/-- An application with disjoint time windows can emit a timer row even
    while an earlier eligible row is still waiting for relay progress. -/
theorem precedes_timeout (row deadline timeout : Nat)
    (early : row < deadline) (due : deadline ≤ timeout) : row < timeout := by
  omega

end MzAgents.Capacity

namespace MzAgents.Assignment

/-- A closed assignment remains readable after further input progress.
    The trim floor accounts for both queued and active assignments. -/
theorem readable (epoch frontier nextFrontier floor : Nat)
    (closed : epoch < frontier) (progress : frontier ≤ nextFrontier)
    (retained : floor ≤ epoch) :
    floor ≤ epoch ∧ epoch < nextFrontier := by
  omega

/-- Each dynamic lookup takes the assignment epoch. Two assignments can
    share a source clock value and still observe different inputs. -/
structure Assignment where
  epoch : Nat
  millis : Nat

def fetch {α : Type} (history : Nat → α) (job : Assignment) : α :=
  history job.epoch

theorem pin_across_progress {α : Type} (before after : Nat → α) (job : Assignment)
    (upper : Nat) (closed : job.epoch < upper)
    (sealed : ∀ t, t < upper → before t = after t) :
    fetch before job = fetch after job :=
  sealed job.epoch closed

end MzAgents.Assignment

namespace MzAgents.Assignment

/-- A provider reply can finish only the assignment that sent it. -/
def release (busy : Option (Nat × Nat)) (reply : Nat × Nat) :=
  if busy = some reply then none else busy

theorem stale_reply (slot old current : Nat) (later : old < current) :
    release (some (slot, current)) (slot, old) = some (slot, current) := by
  simp [release, Nat.ne_of_gt later]

end MzAgents.Assignment

namespace MzAgents.Capacity

/-- Local replacements charge the difference. Promotion costs zero. -/
theorem replaceUnits (other old target : Int) :
    (other + old) + (target - old) = other + target := by omega

/-- Every charge retired by a clean sample settled by its start pin. -/
theorem cleanSample (pin : Nat) (outstanding : Nat → Prop)
    (clean : ¬ ∃ t, outstanding t ∧ pin < t) :
    ∀ t, outstanding t → t ≤ pin := by
  intro t ht
  apply Nat.le_of_not_lt
  intro h
  exact clean ⟨t, ht, h⟩

end MzAgents.Capacity

namespace MzAgents.Claims

/-- A single conjunction admits the whole vector. Each partition sees
    at most its reservation even after the worker returns actual usage. -/
theorem settle {K : Type} (used limit reserved actual : K → Nat)
    (fits : ∀ k, used k + reserved k ≤ limit k)
    (bounded : ∀ k, actual k ≤ reserved k) :
    ∀ k, used k + actual k ≤ limit k := by
  intro k
  exact Nat.le_trans (Nat.add_le_add_left (bounded k) _) (fits k)

/-- A final decision and a provider may share capacity. Any subset of
    the funded calls that gets a worker still fits after earlier work. -/
theorem dispatch (used booked funded assigned cap : Nat)
    (fits : used + booked + funded ≤ cap) (subset : assigned ≤ funded) :
    used + booked + assigned ≤ cap := by
  omega

end MzAgents.Claims

namespace MzAgents.Authority

inductive Status where
  | waiting | booked | released
  deriving DecidableEq

inductive Evidence where
  | stale | withdrawn | live (value : Nat)

open Status Evidence

/-- Only a current vote on matching terms can convert this reservation.
    The vote is a snapshot input. It is never latched during repair. -/
def resolve (terms : Nat) (proof : Evidence) (approve release : Bool) : Status :=
  if release then released else
    match proof with
    | stale => waiting
    | withdrawn => released
    | live v => if v = terms then (if approve then booked else waiting) else released

theorem exact (terms : Nat) (proof : Evidence) (approve release : Bool) :
    resolve terms proof approve release = booked ↔
      release = false ∧ approve = true ∧ proof = live terms := by
  cases proof <;> cases release <;> cases approve <;> simp [resolve] <;> split <;> simp_all

theorem repair (terms : Nat) (approve : Bool) :
    resolve terms stale approve false = waiting := by rfl

theorem expiry (terms : Nat) (proof : Evidence) (approve : Bool) :
    resolve terms proof approve true = released := by rfl

/-- The absolute deadline is frozen when the proposal binds. -/
def review (now deadline terms : Nat) (proof : Evidence) (approve reject : Bool) : Status :=
  if now < deadline then resolve terms proof approve reject else released

theorem deadlineWins (now deadline terms : Nat) (proof : Evidence) (approve reject : Bool)
    (due : deadline ≤ now) : review now deadline terms proof approve reject = released := by
  simp [review, Nat.not_lt.mpr due]

theorem conversion (now deadline terms : Nat) (proof : Evidence) (approve reject : Bool) :
    review now deadline terms proof approve reject = booked ↔
      now < deadline ∧ reject = false ∧ approve = true ∧ proof = live terms := by
  by_cases timely : now < deadline <;> simp [review, timely, exact]

end MzAgents.Authority
