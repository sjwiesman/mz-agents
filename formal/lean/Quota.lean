namespace MzAgents.Quota

/-- Between a pin and admission, usage can increase only by new successful
    reservations. Settlements, skips and expiry can only decrease usage. -/
theorem safe (atPin now capacity before admitted quote : Nat)
    (within : atPin ≤ capacity)
    (bound : now ≤ atPin + admitted)
    (fits : before + admitted + quote ≤ before + (capacity - atPin)) :
    now + quote ≤ capacity := by
  omega

/-- A checkpoint replaces all earlier successful debits by their sum.
    Quotes remain absolute even when active usage has since fallen. -/
theorem compact (prior tail : List Nat) (quote ceiling : Nat) :
    (prior ++ tail).sum + quote ≤ ceiling ↔
      ([prior.sum] ++ tail).sum + quote ≤ ceiling := by
  simp [List.sum_append]

/-- An exact reply does not need a fresh pin for any budget. -/
theorem refund (other reserved actual capacity : Nat)
    (bounded : actual ≤ reserved) (room : other + reserved ≤ capacity) :
    other + actual ≤ capacity := by
  omega

end MzAgents.Quota
