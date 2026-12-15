namespace MzAgents.Freeze

/-- An encoded local result can include the JSON text "null".
    Absence here means the copy did not happen. -/
def copy (answer : String) (authorized : Bool) : Option String :=
  if authorized then some answer else none

/-- A guard must cover every earlier surviving write that can invalidate
    the checked proof. Extra guards can reject a valid copy conservatively. -/
theorem safe (answer : String) (live : Bool) (changed guards : List Nat)
    (covers : ∀ k ∈ changed, k ∈ guards)
    (accepted : copy answer live = some answer)
    (noConflict : ∀ k ∈ guards, k ∉ changed) :
    live = true ∧ changed = [] := by
  constructor
  · cases live <;> simp_all [copy]
  · cases changed with
    | nil => rfl
    | cons k rest =>
      have mem : k ∈ k :: rest := by simp
      exact False.elim (noConflict k (covers k mem) mem)

/-- Two continuations of the same prefix can disagree at delivery.
    No immutable decision at that prefix matches both. -/
theorem noEarlyDecision (answer : String) (decision : Option String) :
    ¬ (decision = copy answer true ∧ decision = copy answer false) := by
  simp [copy]
  grind

end MzAgents.Freeze
