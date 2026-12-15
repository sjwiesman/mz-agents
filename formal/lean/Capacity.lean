namespace MzAgents.Capacity

/-- The absolute ceiling tests the gross requirement before applying
    the proposal's own change. All terms may be signed, including room. -/
theorem quote (prior current room need change : Int) :
    current + change ≤ prior + room - need + change ↔
    need ≤ room - (current - prior) := by
  omega

/-- When the mark and limit are unchanged, the net change to live usage
    agrees with the change to the cumulative counter. Its historical
    level need not agree with live usage at the pin. -/
theorem fits (prior current limit used live need change : Int)
    (stable : live - used = current - prior) :
    current + change ≤ prior + (limit - used) - need + change ↔
    live + need ≤ limit := by
  omega

/-- An unchecked credit can reduce an already excessive load. A checked
    positive change cannot exceed its gross requirement. -/
theorem bounded (live limit need change : Int)
    (valid : change ≤ need) (allowed : need ≤ 0 ∨ live + need ≤ limit) :
    live + change ≤ max live limit := by
  omega

/-- A signed prefix compacts to one value per lane even after releases. -/
theorem compact (prior tail : List Int) (change ceiling : Int) :
    (prior ++ tail).sum + change ≤ ceiling ↔
      ([prior.sum] ++ tail).sum + change ≤ ceiling := by
  simp [List.sum_append]

/-- The target replaces exactly this owner's previous contribution.
    Withdrawing uses a zero target. Promotion uses the identical target. -/
theorem replacement (others prior target : Nat) :
    (others : Int) + prior + ((target : Int) - prior) = others + (target : Int) := by
  omega

/-- A rejected increase leaves the entire prior charge in place. A
    reduction can proceed even after the supply fell below usage. -/
theorem transition (used prior target limit : Int) (owns : 0 ≤ prior ∧ prior ≤ used)
    (positive : 0 ≤ target) :
    let next := if target ≤ prior ∨ used + (target - prior) ≤ limit
                then used + (target - prior) else used
    0 ≤ next ∧ next ≤ max used limit := by
  dsimp
  split <;> omega

end MzAgents.Capacity
