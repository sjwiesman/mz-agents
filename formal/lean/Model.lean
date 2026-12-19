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

namespace MzAgents.Assignment

/-- Both lists are already ordered. One recursive round takes their heads. -/
def pair : List Nat → List Nat → List (Nat × Nat)
  | a :: as, s :: ss => (a, s) :: pair as ss
  | _, _ => []

/-- The listener's slot limit suffices even with arbitrarily many queued owners. -/
theorem ranked (owners slots : List Nat) (k : Nat) (bound : slots.length ≤ k) :
    (owners.take k).zip (slots.take k) = pair owners slots := by
  induction slots generalizing owners k with
  | nil => cases owners <;> simp [pair]
  | cons s ss ih =>
    cases k with
    | zero => simp at bound
    | succ k =>
      cases owners with
      | nil => simp [pair]
      | cons a as =>
        simp only [List.length_cons, Nat.succ_le_succ_iff] at bound
        simp [pair, ih as k bound]

/-- Project the scheduler onto one owner. A held assignment keeps its pin.
    A return releases the owner even when validation fails. The same close
    can issue a new pin after publishing the previous result. -/
def advance (pin : Option Nat) (epoch : Nat) (returns start : Bool) :=
  if start then some epoch else if returns then none else pin

theorem owner_bound (pin : Option Nat) (version epoch : Nat) (returns win start : Bool)
    (prior : ∀ p, pin = some p → version ≤ p)
    (closed : version ≤ epoch) (authorized : win → returns) :
    ∀ p, advance pin epoch returns start = some p → (if win then epoch else version) ≤ p := by
  cases start <;> cases returns <;> cases win <;>
    simp_all [advance]

end MzAgents.Assignment

namespace MzAgents.Resolver

open Classical

/-- At the closing source revision each reply has one exclusively owned
    write. Admission handles permanent identities and charges separately. -/
def assigned (s : Image) (t : Tx) : Prop :=
  t.pin < t.epoch ∧ t.once = [] ∧ t.lanes = [] ∧ t.alternatives = [] ∧
  ∃ owner, t.writes = [owner] ∧ s.version owner ≤ t.pin

/-- Sending two replies for one owner or writing a source key that another
    worker reads would violate this relation. -/
def independent (a b : Tx) : Prop :=
  ∀ k ∈ b.reads ++ b.writes, k ∉ a.writes

noncomputable def guard (s : Image) (t : Tx) : Verdict :=
  if ∀ k ∈ t.reads, s.version k ≤ t.pin then .accept else .skip

theorem owner_check (s : Image) (t : Tx) (ok : assigned s t) :
    verdict s t = guard s t := by
  obtain ⟨pin, once, lanes, alt, owner, write, version⟩ := ok
  have eq : (∀ k, k ∈ t.reads ∨ k = owner → s.version k ≤ t.pin) ↔
            (∀ k ∈ t.reads, s.version k ≤ t.pin) := by
    constructor
    · exact fun h k hk => h k (.inl hk)
    · rintro h k (hk | rfl)
      · exact h k hk
      · exact version
  simp [verdict, choose, guard, bound, pin, once, lanes, write, eq]

/-- Applying any verdict for the head leaves every other ticket's version
    checks unchanged, including guards discovered only at completion. -/
theorem untouched (s : Image) (a b : Tx) (sep : independent a b) (v : Verdict)
    (k : Nat) (hk : k ∈ b.reads ++ b.writes) :
    (applyVerdict s a v).version k = s.version k := by
  have absent := sep k hk
  have alt : k ∉ a.alternatives := fun h => absent (a.subset k h)
  cases v <;> simp [applyVerdict, publish, fallback, absent, alt]

/-- Evaluate all guards against one source snapshot. The result is exactly
    the serial verdict list for an arbitrary number of returning workers. -/
theorem guard_serial (s : Image) (batch : List Tx)
    (valid : ∀ t ∈ batch, assigned s t) (sep : batch.Pairwise independent) :
    run s batch = batch.map (guard s) := by
  induction batch generalizing s with
  | nil => rfl
  | cons a rest ih =>
    obtain ⟨apart, later⟩ := List.pairwise_cons.mp sep
    let next := applyVerdict s a (verdict s a)
    have same (b : Tx) (hb : b ∈ rest) (k : Nat) (hk : k ∈ b.reads ++ b.writes) :
        next.version k = s.version k := untouched s a b (apart b hb) _ k hk
    have validNext : ∀ b ∈ rest, assigned next b := by
      intro b hb
      obtain ⟨pin, once, lanes, alt, o, w, head⟩ := valid b (List.mem_cons_of_mem _ hb)
      exact ⟨pin, once, lanes, alt, o, w, by rw [same b hb o (by simp [w])]; exact head⟩
    have mapped : rest.map (guard next) = rest.map (guard s) := by
      apply List.map_congr_left
      intro b hb
      unfold guard
      have eq : (∀ k ∈ b.reads, next.version k ≤ b.pin) ↔
                (∀ k ∈ b.reads, s.version k ≤ b.pin) := by
        constructor <;> intro h k hk
        · rw [← same b hb k (List.mem_append_left _ hk)]
          exact h k hk
        · rw [same b hb k (List.mem_append_left _ hk)]
          exact h k hk
      simp only [eq]
    rw [run, List.map_cons, ih next validNext later, mapped, owner_check s a (valid a (by simp))]

/-- Specializing the general fixed point is sound for the scheduler's batch. -/
theorem guard_equivalent (prior batch : List Tx) (guesses : List Verdict)
    (size : guesses.length = batch.length)
    (valid : ∀ t ∈ batch, assigned (checkpoint prior) t) (sep : batch.Pairwise independent) :
    rounds prior batch batch.length guesses = batch.map (guard (checkpoint prior)) := by
  rw [equivalent prior batch guesses size, guard_serial _ _ valid sep]

/-- The carried revisions after a cut. A revision at or before the oldest
    pin among assignments still running is replaced by version zero. -/
def prune (s : Image) (oldest : Nat) : Image :=
  { s with version := fun k => if oldest < s.version k then s.version k else 0 }

/-- Pruning preserves every guard whose pin is at or after the oldest
    running pin, which covers every ticket a later cut can close. -/
theorem pruned (s : Image) (t : Tx) (oldest : Nat) (covered : oldest ≤ t.pin) :
    guard (prune s oldest) t = guard s t := by
  unfold guard prune
  have eq : (∀ k ∈ t.reads, (if oldest < s.version k then s.version k else 0) ≤ t.pin) ↔
            (∀ k ∈ t.reads, s.version k ≤ t.pin) := by
    constructor <;> intro h k hk <;> have := h k hk <;> split at * <;> omega
  simp only [eq]

/-- The bound carries to the next cut. Assignments still running keep their
    pins, and a new one pins at the closing epoch, which is at least every
    pruned revision. So the next oldest pin is at least this one. -/
theorem covered_next (oldest epoch : Nat) (held started : List Nat)
    (running : ∀ p ∈ held, oldest ≤ p) (closed : oldest ≤ epoch)
    (fresh : ∀ p ∈ started, p = epoch) :
    ∀ p ∈ held ++ started, oldest ≤ p := by
  intro p hp
  rcases List.mem_append.mp hp with h | h
  · exact running p h
  · rw [fresh p h]; exact closed

end MzAgents.Resolver

namespace MzAgents.Timeline

/-- A progress frontier closes through its predecessor. Only a fresh cut
    covering the read after arrival may incorporate this reply. -/
def ready (upper fence progress : Nat) : Prop :=
  upper < progress ∧ fence < progress

theorem reply_closed (upper fence progress : Nat) (positive : 0 < upper) :
    ready upper fence progress ↔ upper ≤ progress - 1 ∧ fence ≤ progress - 1 := by
  unfold ready
  omega

/-- A revision after the pin, including a change at the fence, is in
    the closed prefix before the reply can use its guarded read. -/
theorem guarded_edit (pin upper fence progress edit : Nat)
    (assigned : pin < upper) (changed : pin < edit) (committed : edit ≤ fence)
    (closed : ready upper fence progress) :
    pin < progress - 1 ∧ pin < edit ∧ edit ≤ progress - 1 := by
  unfold ready at *
  omega

/-- Delaying both signs of a timer keeps the interval half open. -/
theorem delayed_interval (start stop due t : Nat) :
    max start due ≤ t ∧ t < max stop due ↔ start ≤ t ∧ due ≤ t ∧ t < stop := by
  omega

/-- One large frontier advance observes exactly the same event times as
    two smaller advances, including a receipt at the separating time. -/
theorem split_progress (lo mid hi t : Nat) (a : lo ≤ mid) (b : mid ≤ hi) :
    lo ≤ t ∧ t < hi ↔ (lo ≤ t ∧ t < mid) ∨ (mid ≤ t ∧ t < hi) := by
  omega

/-- The receipt and a simultaneous source change first become visible
    together, even if a single seal also closes later timestamps. -/
theorem receipt_with_source (allocation edit upper : Nat)
    (same : edit = allocation + 1) :
    (allocation + 1 < upper ∧ edit < upper) ↔ allocation + 2 ≤ upper := by
  omega

end MzAgents.Timeline

namespace MzAgents.Stream

/-- The slot and epoch select the active assignment. Only a complete
    sequence including the last batch may replace the current decision. -/
def finish (active reply : Nat × Nat) (expected staged batch previous : List Nat) :=
  if active = reply ∧ staged ++ batch = expected then staged ++ batch else previous

theorem stale (active reply : Nat × Nat) (expected staged batch previous : List Nat)
    (different : active ≠ reply) :
    finish active reply expected staged batch previous = previous := by
  simp [finish, different]

theorem incomplete (active reply : Nat × Nat) (expected staged batch previous : List Nat)
    (bad : staged ++ batch ≠ expected) :
    finish active reply expected staged batch previous = previous := by
  simp [finish, bad]

theorem split (active : Nat × Nat) (first mid last previous : List Nat) :
    finish active active (first ++ mid ++ last) first (mid ++ last) previous =
    finish active active (first ++ mid ++ last) (first ++ mid) last previous := by
  simp [finish, List.append_assoc]

end MzAgents.Stream

namespace MzAgents.Waits

/-- A missing operation blocks the whole group, including any refusals. -/
def selectMembers (pinned : List Bool) : List Bool :=
  if false ∈ pinned then pinned.filter (fun ready => !ready) else pinned

theorem partial_group (pinned : List Bool) (missing : false ∈ pinned) :
    false ∈ selectMembers pinned ∧ true ∉ selectMembers pinned := by
  simp [selectMembers, missing]

theorem terminal_group (pinned : List Bool) (ready : false ∉ pinned) :
    selectMembers pinned = pinned := by
  simp [selectMembers, ready]

def withheld (pinned : List Bool) : List Bool :=
  if false ∈ pinned then pinned.filter id else []

theorem coverage (pinned : List Bool) :
    (selectMembers pinned).length + (withheld pinned).length = pinned.length := by
  by_cases missing : false ∈ pinned
  · simp only [selectMembers, withheld, if_pos missing]
    clear missing
    induction pinned with
    | nil => rfl
    | cons b rest ih =>
      cases b <;> simp at ih ⊢ <;> omega
  · simp [selectMembers, withheld, missing]

end MzAgents.Waits
