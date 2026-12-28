/-! A change of demand can coincide with the loss of a running evaluation.
    Only an answer or confirmed retirement clears its process history. -/
namespace MzAgents.Isolation

structure Cut where
  requested : Bool
  held : Bool
  present : Bool
  blocked : Bool
  terminal : Bool
  answered : Bool
  died : Bool

def keep (c : Cut) : Bool :=
  c.held || (!c.terminal && (c.present || c.blocked))

def advance (n : Nat) (c : Cut) : Nat :=
  if c.answered || !keep c then 0 else if c.died then n + 1 else n

theorem demand (n : Nat) (c : Cut) (b : Bool) :
    advance n { c with requested := b } = advance n c := rfl

theorem cleared (n : Nat) (c : Cut) (h : c.answered = true ∨ keep c = false) :
    advance n c = 0 := by
  rcases h with h | h <;> simp [advance, h]

/-- Over any sequence without an answer or retirement, every death counts,
    including one in the same cut as a suspension. -/
theorem history (cs : List Cut) (n : Nat)
    (live : ∀ c ∈ cs, keep c = true ∧ c.answered = false) :
    cs.foldl advance n = n + (cs.filter Cut.died).length := by
  induction cs generalizing n with
  | nil => simp
  | cons c cs ih =>
    obtain ⟨hk, ha⟩ := live c (by simp)
    rw [List.foldl_cons, ih _ (fun x hx => live x (by simp [hx]))]
    cases hd : c.died <;> simp [advance, hk, ha, hd] <;> omega

theorem apart (cs : List Cut) (n : Nat)
    (live : ∀ c ∈ cs, keep c = true ∧ c.answered = false) (isolated : 2 ≤ n) :
    2 ≤ cs.foldl advance n := by
  rw [history cs n live]
  omega

end MzAgents.Isolation
