/-
The gate's conflict rule (05_gate.sql), in Lean 4 core (no Mathlib).

`versions` is transcribed as written, over `valid_intents`, and again over `owned`. The first
admits a contested version while the other declarer is rolled back. The second does not.
Check with:  lean Conflict.lean   (silent on success)
-/
namespace MzAgents.Conflict

/-- One effect declaration of one live case: a row of `owned` with kind `effect`. `valid` says
the row is also in `valid_intents`: the newest run of `owner` declares it and is not in
`rollback`. A declaration with `valid = false` is still owned: its run is rolled back, or a
newer run is pending and an older owning run holds it. One action is modelled, so `key` stands
for (action, key), and `eff` for (effect_id, args). -/
structure Decl where
  owner : Nat
  eff : Nat
  key : Nat
  ready : Nat
  valid : Bool
  deriving DecidableEq, Repr

abbrev World := List Decl

/-- `on_conflict` of the action. -/
inductive Policy where
  | hold | first
  deriving DecidableEq, Repr

/-- `conflict_resolutions`: the effect an operator chose most recently for a key. -/
abbrev Resolution := Nat → Option Nat

/-- The `ORDER BY` of the `first` arm of `candidates`: another version whose settle window ends
earlier, ties broken by effect ID. -/
def before (o v : Decl) : Bool :=
  o.eff != v.eff && (decide (o.ready < v.ready) || (o.ready == v.ready && decide (o.eff < v.eff)))

/-- `candidates` over a pool of versions: the operator's choice when the key has one, else under
`first` the version no other version of the key precedes, else every version. -/
def candidate (pool : World) (p : Policy) (r : Resolution) (v : Decl) : Bool :=
  match r v.key with
  | some c => v.eff == c
  | none =>
    match p with
    | .first => pool.all fun o => !(o.key == v.key && before o v)
    | .hold => true

/-- The `conflict` arm of `blocked_admissions`: another candidate of the same key. -/
def conflict (pool : World) (p : Policy) (r : Resolution) (v : Decl) : Bool :=
  pool.any fun o => candidate pool p r o && o.key == v.key && o.eff != v.eff

/-- `versions` as written: the declarations of valid runs. -/
def versions (w : World) : World := w.filter (·.valid)

/-- `admissible` as written, for effect `e` on key `k`: a candidate among `versions` that no
other candidate among `versions` conflicts with. The settle window, pauses, checks, budgets and
`held_effects` are left out: they only remove rows. -/
def admissibleW (w : World) (p : Policy) (r : Resolution) (e k : Nat) : Bool :=
  (versions w).any fun v =>
    v.eff == e && v.key == k && candidate (versions w) p r v && !conflict (versions w) p r v

/-- The fixed rule: candidates and conflicts are computed over every owned declaration, valid
or not. Only the effect's own declaration has to be valid. -/
def admissibleF (w : World) (p : Policy) (r : Resolution) (e k : Nat) : Bool :=
  w.any fun v => v.valid && v.eff == e && v.key == k && candidate w p r v && !conflict w p r v

/-- `claims`: the effect holding each key. -/
abbrev Claims := Nat → Option Nat

/-- `eligible`: admissible, and the key unclaimed. The runtime admits what is eligible. -/
def eligibleW (w : World) (p : Policy) (r : Resolution) (cl : Claims) (e k : Nat) : Bool :=
  admissibleW w p r e k && (cl k).isNone

def eligibleF (w : World) (p : Policy) (r : Resolution) (cl : Claims) (e k : Nat) : Bool :=
  admissibleF w p r e k && (cl k).isNone

/-- The admission: `e` takes key `k`. -/
def admit (cl : Claims) (e k : Nat) : Claims := fun k' => if k' = k then some e else cl k'

/-- `superseded` in `effect_status`: a valid declaration whose key another effect holds. -/
def superseded (w : World) (cl : Claims) (e k : Nat) : Bool :=
  (versions w).any (fun v => v.eff == e && v.key == k) &&
    (match cl k with
     | some h => h != e
     | none => false)

/-- A rollback or a re-run changes which declarations are valid and nothing else. -/
def revalidate (f : Decl → Bool) (w : World) : World := w.map fun d => { d with valid := f d }

/-! ## The finding: the rule as written admits a contested version -/

/-- Ticket X (owner 0) declares refund A (effect 10), ticket Y (owner 1) refund B (effect 11),
both for order key 7, both past their settle windows. -/
def both : World :=
  [⟨0, 10, 7, 0, true⟩, ⟨1, 11, 7, 0, true⟩]

/-- An unrelated field Y read changed: Y's run is in `rollback`. Y still owns B. -/
def yRolledBack : World := revalidate (fun d => d.owner != 1) both

/-- The same for X. -/
def xRolledBack : World := revalidate (fun d => d.owner != 0) both

def noChoice : Resolution := fun _ => none
def noClaims : Claims := fun _ => none

/-- With both runs valid the key is in conflict and neither refund is eligible. -/
theorem both_held :
    eligibleW both .hold noChoice noClaims 10 7 = false ∧
    eligibleW both .hold noChoice noClaims 11 7 = false := by decide

/-- Finding 4. While Y's run is rolled back, with no operator choice and with Y still owning B,
A is eligible. Once A holds the key and Y's re-run declares B again, B is superseded. -/
theorem written_admits_contested :
    (∃ d ∈ yRolledBack, d.owner = 1 ∧ d.eff = 11 ∧ d.key = 7) ∧
    eligibleW yRolledBack .hold noChoice noClaims 10 7 = true ∧
    superseded both (admit noClaims 10 7) 11 7 = true := by decide

/-- Which refund is paid is decided by which run was rolled back, not by an operator. -/
theorem written_winner_is_an_accident :
    eligibleW yRolledBack .hold noChoice noClaims 10 7 = true ∧
    eligibleW xRolledBack .hold noChoice noClaims 11 7 = true := by decide

/-- So admission as written is not stable under a rollback of another owner's run. -/
theorem written_not_stable :
    ∃ (w : World) (f : Decl → Bool) (e k : Nat),
      (∀ d ∈ w, d.eff = e → f d = d.valid) ∧
      admissibleW (revalidate f w) .hold noChoice e k ≠ admissibleW w .hold noChoice e k :=
  ⟨both, fun d => d.owner != 1, 10, 7, by decide, by decide⟩

/-- Under `first`, B's window ends first (ready 1 before 2). As written, A wins anyway while
B's declarer is rolled back. -/
def staggered : World :=
  [⟨0, 10, 7, 2, true⟩, ⟨1, 11, 7, 1, true⟩]

theorem written_first_flips :
    admissibleW staggered .first noChoice 10 7 = false ∧
    admissibleW (revalidate (fun d => d.owner != 1) staggered) .first noChoice 10 7 = true := by
  decide

/-! ## The fixed rule -/

/-- On the trace of the finding the fixed rule keeps both refunds held. -/
theorem fixed_holds_contested :
    eligibleF yRolledBack .hold noChoice noClaims 10 7 = false ∧
    eligibleF xRolledBack .hold noChoice noClaims 11 7 = false ∧
    admissibleF (revalidate (fun d => d.owner != 1) staggered) .first noChoice 10 7 = false := by
  decide

/-- The operator's choice still clears the conflict. -/
theorem fixed_resolves :
    eligibleF yRolledBack .hold (fun _ => some 10) noClaims 10 7 = true ∧
    eligibleF yRolledBack .hold (fun _ => some 10) noClaims 11 7 = false := by decide

theorem candidate_hold_unresolved (w : World) (r : Resolution) (v : Decl) (h : r v.key = none) :
    candidate w .hold r v = true := by
  simp [candidate, h]

/-- No last-writer-wins, for `hold`. An effect the fixed rule admits on key `k` is the operator's
choice, or no owner of any validity declares another version of `k`. -/
theorem fixed_hold_safe (w : World) (r : Resolution) (e k : Nat)
    (h : admissibleF w .hold r e k = true) :
    r k = some e ∨ (r k = none ∧ ∀ d ∈ w, d.key = k → d.eff = e) := by
  simp only [admissibleF, List.any_eq_true, Bool.and_eq_true, beq_iff_eq] at h
  obtain ⟨v, _, ⟨⟨⟨⟨_, hve⟩, hvk⟩, hc⟩, hn⟩⟩ := h
  subst hve hvk
  cases hr : r v.key with
  | some c =>
    left
    simp [candidate, hr] at hc
    simp [hc]
  | none =>
    right
    refine ⟨rfl, fun d hd hk => ?_⟩
    apply Classical.byContradiction
    intro hne
    have : conflict w .hold r v = true := by
      simp only [conflict, List.any_eq_true, Bool.and_eq_true]
      exact ⟨d, hd, ⟨candidate_hold_unresolved w r d (by rw [hk]; exact hr), by simp [hk]⟩,
        by simp [hne]⟩
    simp [this] at hn

/-- The explicit tie-break, for `first`. An effect the fixed rule admits on key `k` is the
operator's choice, or no owner of any validity declares a version of `k` that precedes it. -/
theorem fixed_first_safe (w : World) (r : Resolution) (e k : Nat)
    (h : admissibleF w .first r e k = true) :
    r k = some e ∨
      (r k = none ∧ ∃ v ∈ w, v.eff = e ∧ v.key = k ∧ ∀ d ∈ w, d.key = k → before d v = false) := by
  simp only [admissibleF, List.any_eq_true, Bool.and_eq_true, beq_iff_eq] at h
  obtain ⟨v, hv, ⟨⟨⟨⟨_, hve⟩, hvk⟩, hc⟩, _⟩⟩ := h
  subst hve hvk
  cases hr : r v.key with
  | some c =>
    left
    simp [candidate, hr] at hc
    simp [hc]
  | none =>
    right
    refine ⟨rfl, v, hv, rfl, rfl, fun d hd hk => ?_⟩
    simp only [candidate, hr, List.all_eq_true] at hc
    have := hc d hd
    simpa [hk] using this

/-- Whatever the validity of the other declarations, a second owned version keeps an unresolved
key held. This is the negation of the finding's trace. -/
theorem fixed_blocks_while_contested (w : World) (r : Resolution) (e k : Nat) (d : Decl)
    (hd : d ∈ w) (hk : d.key = k) (hne : d.eff ≠ e) (hr : r k = none) (f : Decl → Bool) :
    admissibleF (revalidate f w) .hold r e k = false := by
  cases h : admissibleF (revalidate f w) .hold r e k with
  | false => rfl
  | true =>
    rcases fixed_hold_safe _ r e k h with h1 | ⟨_, h2⟩
    · simp [hr] at h1
    · exact absurd (h2 { d with valid := f d } (List.mem_map.mpr ⟨d, hd, rfl⟩) hk) hne

/-! ## Stability: admission does not depend on transient invalidity -/

theorem candidate_revalidate (f : Decl → Bool) (w : World) (p : Policy) (r : Resolution)
    (v : Decl) (b : Bool) :
    candidate (revalidate f w) p r { v with valid := b } = candidate w p r v := by
  cases p <;> simp [candidate, revalidate, List.all_map, before, Function.comp_def]

theorem conflict_revalidate (f : Decl → Bool) (w : World) (p : Policy) (r : Resolution)
    (v : Decl) (b : Bool) :
    conflict (revalidate f w) p r { v with valid := b } = conflict w p r v := by
  simp only [conflict]
  rw [revalidate, List.any_map, ← revalidate]
  congr 1
  funext o
  simp only [Function.comp_apply]
  rw [candidate_revalidate]

theorem any_congr {α : Type} (l : List α) (f g : α → Bool) (h : ∀ x ∈ l, f x = g x) :
    l.any f = l.any g := by
  induction l with
  | nil => rfl
  | cons a t ih =>
    simp only [List.any_cons]
    rw [h a (by simp), ih (fun x hx => h x (by simp [hx]))]

/-- Admission under the fixed rule is a function of what is owned and of the validity of the
effect's own declarations. Rolling back and re-running any run that does not declare `e`, for
any reason and any number of times, leaves the admission of `e` as it was. -/
theorem fixed_stable (f : Decl → Bool) (w : World) (p : Policy) (r : Resolution) (e k : Nat)
    (hf : ∀ d ∈ w, d.eff = e → f d = d.valid) :
    admissibleF (revalidate f w) p r e k = admissibleF w p r e k := by
  simp only [admissibleF]
  rw [revalidate, List.any_map, ← revalidate]
  apply any_congr
  intro d hd
  simp only [Function.comp_apply]
  rw [candidate_revalidate, conflict_revalidate]
  by_cases he : d.eff = e
  · rw [hf d hd he]
  · have hb : (d.eff == e) = false := by simpa using he
    simp [hb]

/-- The same for eligibility: the claim table is not touched by a rollback. -/
theorem fixed_eligible_stable (f : Decl → Bool) (w : World) (p : Policy) (r : Resolution)
    (cl : Claims) (e k : Nat) (hf : ∀ d ∈ w, d.eff = e → f d = d.valid) :
    eligibleF (revalidate f w) p r cl e k = eligibleF w p r cl e k := by
  simp [eligibleF, fixed_stable f w p r e k hf]

/-- On worlds where every owned declaration is valid the two rules agree: the fix changes
nothing while no run is rolled back or re-deciding. -/
theorem fixed_eq_written_when_valid (w : World) (p : Policy) (r : Resolution) (e k : Nat)
    (h : ∀ d ∈ w, d.valid = true) : admissibleF w p r e k = admissibleW w p r e k := by
  have hv : versions w = w := by
    simp only [versions]
    exact List.filter_eq_self.mpr h
  simp only [admissibleF, admissibleW, hv]
  apply any_congr
  intro d hd
  simp [h d hd]

end MzAgents.Conflict
