namespace MzAgents.Node

/-- A proof binds the visible result, the evidence to watch, and local declarations. -/
structure Proof (Value Read Action : Type) where
  value : Value
  reads : List Read
  declarations : List Action

variable {V R A : Type}

/-- A completed caller may keep its result while adopting the replacement evidence. -/
def rebind (caller : V → V) (old fresh : Proof V R A) : Proof V R A :=
  { fresh with value := caller old.value }

theorem rebind_matches_cold (caller : V → V) (old fresh : Proof V R A)
    (same : old.value = fresh.value) :
    rebind caller old fresh = { fresh with value := caller fresh.value } := by
  simp [rebind, same]

/-- The shortcut may propagate through any chain of unchanged pure callers. -/
theorem cutoff (chain : List (V → V)) (old fresh : Proof V R A)
    (same : old.value = fresh.value) :
    chain.foldl (fun v f => f v) old.value = chain.foldl (fun v f => f v) fresh.value := by
  rw [same]

/-- Invalidating a retained decision cannot turn it into an accepted empty decision. -/
def clears (current : Prop) (confirmed desired : A → Prop) (a : A) : Prop :=
  current ∧ confirmed a ∧ ¬desired a

theorem frozen (current : Prop) (confirmed desired : A → Prop) (stale : ¬current) :
    ∀ a, ¬clears current confirmed desired a :=
  fun _ h => stale h.1

/-- Once a terminal step is sealed, earlier issues still govern replay,
    including earlier uses of the same child. -/
theorem sealedPrefix (issues : List Nat) (slot : Nat) :
    (issues.filter (fun i => i < slot)).isEmpty = true ↔ ∀ i ∈ issues, slot ≤ i := by
  induction issues with
  | nil => simp
  | cons i rest ih =>
    by_cases h : i < slot <;> simp [h, ih] <;> omega

end MzAgents.Node

namespace MzAgents.Pin

/-- A chain of current output edges preserves the source witness. -/
inductive Current {V : Type} (input : V) : V → Prop where
  | source : Current input input
  | consumer {published consumed : V} :
    Current input published → consumed = published → Current input consumed

theorem current_matches_source {V : Type} {input consumed : V}
    (h : Current input consumed) : consumed = input := by
  induction h with
  | source => rfl
  | consumer _ eq ih => exact eq.trans ih

end MzAgents.Pin

namespace MzAgents.NativeGraph

/-- A selected batch may link its new nodes to each other and to prior
    winners. Prior immutable edges stay inside the prior winners. -/
def Closed {α : Type} (edge : α → α → Prop) (nodes : α → Prop) : Prop :=
  ∀ a b, nodes a → edge a b → nodes b

theorem append_closed {α : Type} {edge : α → α → Prop} {old batch : α → Prop}
    (prior : Closed edge old)
    (links : ∀ a b, batch a → edge a b → old b ∨ batch b) :
    Closed edge (fun a => old a ∨ batch a) := by
  intro a b ha hab
  cases ha with
  | inl h => exact Or.inl (prior a b h hab)
  | inr h => exact links a b h hab

/-- The member view follows exact child identities from a selected root. -/
inductive Member {α : Type} (edge : α → α → Prop) (root : α) : α → Prop where
  | start : Member edge root root
  | child {a b} : Member edge root a → edge a b → Member edge root b

theorem no_losing_descendant {α : Type} {edge : α → α → Prop} {wins : α → Prop}
    {root node : α} (closed : Closed edge wins) (selected : wins root)
    (reachable : Member edge root node) : wins node := by
  induction reachable with
  | start => exact selected
  | child _ link ih => exact closed _ _ ih link

end MzAgents.NativeGraph
