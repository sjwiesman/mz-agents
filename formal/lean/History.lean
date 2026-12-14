import Graph

namespace MzAgents.History
open NativeGraph

/-- A checkpoint keeps a set containing each retained root and closed under
    child edges. This includes passive edges and descendants shared by roots. -/
def prune {K V : Type} (keep : K → Prop) [DecidablePred keep] (store : K → Option V)
    (k : K) : Option V :=
  if keep k then store k else none

theorem preserved {K V : Type} {edge : K → K → Prop} (keep : K → Prop)
    [DecidablePred keep] (store : K → Option V) (closed : Closed edge keep)
    {root node : K} (saved : keep root) (path : Member edge root node) :
    prune keep store node = store node := by
  simp [prune, no_losing_descendant closed saved path]

/-- Pruning preserves the reachable graph when edges come from stored bodies. -/
def links {K : Type} (store : K → Option (List K)) (a b : K) : Prop :=
  b ∈ (store a).getD []

theorem reachable {K : Type} (keep : K → Prop) [DecidablePred keep]
    (store : K → Option (List K)) (closed : Closed (links store) keep)
    {root node : K} (saved : keep root) :
    Member (links store) root node ↔ Member (links (prune keep store)) root node := by
  constructor
  · intro path
    induction path with
    | start => exact .start
    | child pathToParent edge ih =>
      exact .child ih (by simpa only [links, preserved keep store closed saved pathToParent] using edge)
  · intro path
    induction path with
    | start => exact .start
    | child pathToParent edge ih =>
      exact .child ih (by simpa only [links, preserved keep store closed saved ih] using edge)

end MzAgents.History
