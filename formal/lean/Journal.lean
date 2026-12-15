namespace MzAgents.Journal

/-- Project one stream in native order. The first body wins for each request. -/
def append {α : Type} (rows : List (Nat × α)) (r : Nat × α) :=
  if r.1 ∈ rows.map Prod.fst then rows else rows ++ [r]

theorem preserved {α : Type} (rows more : List (Nat × α)) :
    ∃ suffix, more.foldl append rows = rows ++ suffix := by
  induction more generalizing rows with
  | nil => exact ⟨[], by simp⟩
  | cons r rs ih =>
    obtain ⟨suffix, eq⟩ := ih (append rows r)
    rw [List.foldl_cons, eq]
    unfold append
    split
    · exact ⟨suffix, rfl⟩
    · exact ⟨r :: suffix, by simp⟩

theorem old_position {α : Type} (rows more : List (Nat × α)) (i : Nat) (h : i < rows.length) :
    (more.foldl append rows)[i]? = rows[i]? := by
  obtain ⟨suffix, eq⟩ := preserved rows more
  simp [eq, List.getElem?_append, h]

theorem unique {α : Type} (rows more : List (Nat × α)) (h : (rows.map Prod.fst).Nodup) :
    ((more.foldl append rows).map Prod.fst).Nodup := by
  induction more generalizing rows with
  | nil => exact h
  | cons r rs ih =>
    apply ih
    unfold append
    split
    · exact h
    · simp_all [List.nodup_append]
      grind

end MzAgents.Journal
