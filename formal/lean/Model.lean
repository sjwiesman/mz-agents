import Resolver
import Graph
import Loops
import Effects
import History
import Journal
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

/-- The resolver counts units. A pending hold replaces its gross units
    with a frozen value. Floor division remains exact for negative room. -/
theorem priced_fit (total need excluded held limit price : Int) (positive : 0 < price) :
    total + need ≤ excluded + (limit - held) / price ↔
      (total + need - excluded) * price + held ≤ limit := by
  have h := Int.le_ediv_iff_mul_le (a := total + need - excluded)
    (b := limit - held) positive
  omega

/-- A pending admission at the same price changes the unit total but preserves
    the absolute ceiling used by every outstanding quote. -/
theorem pending_ceiling (limit held excluded consumed price : Int) (positive : 0 < price) :
    excluded + consumed + (limit - (held + consumed * price)) / price =
      excluded + (limit - held) / price := by
  rw [← Int.sub_sub, Int.sub_mul_ediv_right _ _ (Int.ne_of_gt positive)]
  omega

theorem unpriced (units : Int) : units * 1 = units := Int.mul_one units

inductive Resolution where
  | pending | accepted | released

def usage (consumed credited entry price : Int) (state : Resolution) : Int :=
  let excluded := match state with
    | .accepted => credited
    | _ => consumed
  let held := match state with
    | .pending => consumed * entry
    | _ => 0
  (consumed - excluded) * price + held

theorem held_at_entry (n c entry price : Int) :
    usage n c entry price .pending = n * entry := by simp [usage]

theorem convert_once (n c entry price : Int) :
    usage n c entry price .accepted = (n - c) * price := by simp [usage]

theorem release_all (n c entry price : Int) :
    usage n c entry price .released = 0 := by simp [usage]

/-- An application with disjoint time windows can emit a timer row even
    while an earlier eligible row is still waiting for relay progress. -/
theorem precedes_timeout (row deadline timeout : Nat)
    (early : row < deadline) (due : deadline ≤ timeout) : row < timeout := by
  omega

end MzAgents.Capacity
