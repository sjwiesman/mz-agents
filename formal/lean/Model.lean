import Resolver
import Graph
import Loops
import Effects
import History
import Journal
import Quota

namespace MzAgents.Resolver

/-- Resolving a closed suffix from any initial set of candidates produces
    the serial verdicts starting at the compacted image of prior winners. -/
theorem equivalent (prior tail : List Tx) (guesses : List Bool)
    (size : guesses.length = tail.length) :
    rounds prior tail tail.length guesses = run (checkpoint prior) tail := by
  rw [converges prior tail guesses size, serial]

end MzAgents.Resolver

namespace MzAgents.History

/-- At each exact physical row, whole-group deletion and a signed copy
    agree if every selected row occurs once. A replay violates this premise. -/
theorem retract_once (copies : Int) (selected : Bool) (present : selected → copies = 1) :
    copies + (if selected then -1 else 0) = (if selected then 0 else copies) := by
  cases selected <;> simp_all

end MzAgents.History
