/-
Ownership across the case tree (K3 Own, K4 Hold), in Lean 4 core (no Mathlib).

Each definition transcribes one SQL view as written, over finite relations. `views/` is
`src/mz_workflows/runtime/sql/views/`. A `Rule` is the one place the views and the proposed fix
differ, so every general theorem holds for both, and each counterexample is a concrete
database on which the rule `sql` gives the answer the paper rules out.

Check with:  lean Ownership.lean   (silent on success)

What is abstracted, and stated here once:
* One runtime, so versions are distinct and a case's runs are a list, newest first.
* `Run.fixed` flattens `reached` (views/02_cases.sql:140-178): it lists the effects of every
  sealed scope the run reaches, by a `sealed:` read, a checkpoint, nesting or `prev`, voided
  scopes left out. `Run.effects` and `Run.children` are what the run declared outside sealed
  scopes. A child declared inside a sealed scope is treated like one declared in the body.
* Derived root cases (`undo:`, `revisit:`, `hold:`) are roots like any other. The loop from
  `orphaned` back into `sourced` is the subject of Recursion.lean, not of this file.
* The gate is modelled by its ownership conjuncts only (`valid_intents`, `held_effects`).
  Settle windows, conflicts, budgets, pauses and claims only remove admissions.
-/
namespace MzAgents.Ownership

/-! ## Rows -/

inductive Status where
  | done | pending | failed
  deriving DecidableEq, Repr

/-- One row of `runs` with its intents.
`rolledBack`: the run is in `rollback` (views/03_current.sql:231-235). Only the newest run of a
live case can be, since `rollback` reads `live_intents`.
`accepted`: the run has a row in the proposed table `accepted_runs`. No view as written reads
it. The rule `fix` does.
`timedWait`: the run is pending on timers alone, each read with a deadline after the run's
`read_at` (formal/MODEL.md, DD38). No view as written reads it. The rule `fix` does. -/
structure Run where
  status : Status
  rolledBack : Bool := false
  accepted : Bool := true
  timedWait : Bool := false
  effects : List Nat := []
  fixed : List Nat := []
  children : List Nat := []
  deriving Repr

def Run.isDone (r : Run) : Bool := r.status == .done
/-- The run declares effect `e`, in its body or through a sealed scope it reaches. -/
def Run.names (r : Run) (e : Nat) : Bool := r.effects.contains e || r.fixed.contains e
/-- The run declares child case `k`. -/
def Run.spawns (r : Run) (k : Nat) : Bool := r.children.contains k

/-- The two choices `owning_runs` makes (views/02_cases.sql:72-80).
`completed`: the run bounds ownership, so it withdraws what it and the runs after it omit.
`heldNew`: the newest run's declarations are held. Every older owning run's are held always. -/
structure Rule where
  completed : Run → Bool
  heldNew : Run → Bool

/-- As written. `completed` is `status = 'done'` (02_cases.sql:80 with `latest_done`, :61-65).
`held` is `NOT (r.run_id = n.run_id AND n.status <> 'failed')` (:73). Neither reads `rollback`. -/
def sql : Rule := ⟨Run.isDone, fun r => r.status == .failed⟩

/-- A candidate fix that adds no table: read `rollback` in `owning_runs`. `rollback` holds
newest runs only, so a superseded done run counts as completed whatever it was. -/
def viewsOnly : Rule :=
  ⟨fun r => r.isDone && !r.rolledBack, fun r => r.status == .failed || r.rolledBack⟩

/-- The fixed rule. A run is completed when it is accepted and is done or a timed wait. A
newest run that is failed or rolled back holds its declarations. -/
def fix : Rule :=
  ⟨fun r => r.accepted && (r.isDone || r.timedWait), fun r => r.status == .failed || r.rolledBack⟩

/-! ## One case: `owning_runs`, `declarations` -/

/-- `owning_runs` for one case (views/02_cases.sql:72-80): the newest run, and while that one is
not completed, every run since the newest completed run, that one included. -/
def owning (ρ : Rule) : List Run → List Run
  | [] => []
  | r :: rest => if ρ.completed r then [r] else r :: owning ρ rest

/-- Some owning run satisfies `f`. With `f := (·.names e)` this is "the case has a declaration
of effect `e`, held or not" (`declarations`, views/02_cases.sql:189-205). -/
def ownAny (ρ : Rule) (f : Run → Bool) (rs : List Run) : Bool := (owning ρ rs).any f

def owns (ρ : Rule) (rs : List Run) (e : Nat) : Bool := ownAny ρ (·.names e) rs
def declaresChild (ρ : Rule) (rs : List Run) (k : Nat) : Bool := ownAny ρ (·.spawns k) rs

/-- A declaration that is not held (`declarations.held`, 02_cases.sql:190, :205, from
`owning_runs.held`, :73): only the newest run can make one. -/
def unheld (ρ : Rule) (f : Run → Bool) : List Run → Bool
  | [] => false
  | n :: _ => !ρ.heldNew n && f n

/-- A completed run withdraws what it omits. Kernel `withdraw`, for any rule, effects and
children alike. -/
theorem withdraw (ρ : Rule) (f : Run → Bool) (r : Run) (rs : List Run)
    (h : ρ.completed r = true) : ownAny ρ f (r :: rs) = f r := by
  simp [ownAny, owning, h]

/-- Any other run holds it. Kernel `hold`. -/
theorem hold (ρ : Rule) (f : Run → Bool) (r : Run) (rs : List Run)
    (h : ρ.completed r = false) : ownAny ρ f (r :: rs) = (f r || ownAny ρ f rs) := by
  simp [ownAny, owning, h]

/-- No sequence of runs that are not completed turns an owned declaration into a withdrawn
one. Kernel `hold_keeps`. -/
theorem hold_keeps (ρ : Rule) (f : Run → Bool) (susp rs : List Run)
    (hs : ∀ r ∈ susp, ρ.completed r = false) (h : ownAny ρ f rs = true) :
    ownAny ρ f (susp ++ rs) = true := by
  induction susp with
  | nil => simpa using h
  | cons r t ih =>
    have hr : ρ.completed r = false := hs r (by simp)
    have ht : ownAny ρ f (t ++ rs) = true := ih (fun x hx => hs x (by simp [hx]))
    simp [hold ρ f r _ hr, ht]

/-- Sound and complete for one case, as a statement about the run history alone: the case has
no declaration satisfying `f` exactly when no run makes it, or some completed run omits it and
so does every newer run. Kernel `orphan_iff`, with the specification spelled out. -/
theorem unowned_iff (ρ : Rule) (f : Run → Bool) (rs : List Run) :
    ownAny ρ f rs = false ↔
      (∀ r ∈ rs, f r = false) ∨
      ∃ pre d post, rs = pre ++ d :: post ∧ ρ.completed d = true ∧ f d = false ∧
        ∀ r ∈ pre, f r = false := by
  induction rs with
  | nil => simp [ownAny, owning]
  | cons r t ih =>
    cases hc : ρ.completed r
    · rw [hold ρ f r t hc]
      constructor
      · intro h
        have hr : f r = false := by cases hf : f r <;> simp [hf] at h ⊢
        have ht : ownAny ρ f t = false := by simpa [hr] using h
        rcases ih.mp ht with hall | ⟨pre, d, post, he, hd, hfd, hpre⟩
        · left
          intro x hx
          rcases List.mem_cons.mp hx with rfl | hx
          · exact hr
          · exact hall x hx
        · right
          refine ⟨r :: pre, d, post, by simp [he], hd, hfd, ?_⟩
          intro x hx
          rcases List.mem_cons.mp hx with rfl | hx
          · exact hr
          · exact hpre x hx
      · intro h
        rcases h with hall | ⟨pre, d, post, he, hd, hfd, hpre⟩
        · have hr : f r = false := hall r (by simp)
          have ht : ownAny ρ f t = false := ih.mpr (Or.inl (fun x hx => hall x (by simp [hx])))
          simp [hr, ht]
        · cases pre with
          | nil =>
            simp at he
            rw [← he.1] at hd
            simp [hc] at hd
          | cons p pre' =>
            simp at he
            have hr : f r = false := by rw [he.1]; exact hpre p (by simp)
            have ht : ownAny ρ f t = false :=
              ih.mpr (Or.inr ⟨pre', d, post, he.2, hd, hfd, fun x hx => hpre x (by simp [hx])⟩)
            simp [hr, ht]
    · rw [withdraw ρ f r t hc]
      constructor
      · intro h
        exact Or.inr ⟨[], r, t, rfl, hc, h, by simp⟩
      · intro h
        rcases h with hall | ⟨pre, d, post, he, _, hfd, hpre⟩
        · exact hall r (by simp)
        · cases pre with
          | nil => simp at he; rw [he.1]; exact hfd
          | cons p pre' => simp at he; rw [he.1]; exact hpre p (by simp)

/-- Finding 1, the property, for one case and any rule: if a retained run makes a declaration
the case no longer has, a completed run newer than it omitted the declaration, and so did
every run after that one. Under `fix`, "completed" is "accepted, and done or a timed wait". -/
theorem unowned_only_if_overridden (ρ : Rule) (f : Run → Bool) (rs : List Run)
    (h : ownAny ρ f rs = false) (r : Run) (hr : r ∈ rs) (hf : f r = true) :
    ∃ pre d post, rs = pre ++ d :: post ∧ ρ.completed d = true ∧ f d = false ∧
      (∀ x ∈ pre, f x = false) ∧ r ∈ post := by
  rcases (unowned_iff ρ f rs).mp h with hall | ⟨pre, d, post, he, hd, hfd, hpre⟩
  · rw [hall r hr] at hf; cases hf
  · refine ⟨pre, d, post, he, hd, hfd, hpre, ?_⟩
    rw [he] at hr
    rcases List.mem_append.mp hr with hp | hp
    · rw [hpre r hp] at hf; cases hf
    · rcases List.mem_cons.mp hp with rfl | hp
      · rw [hfd] at hf; cases hf
      · exact hp

/-- Runs older than the newest completed run own nothing, so deleting them changes no
declaration. This is the bound `stale_runs` relies on (views/06_operations.sql:95-104). -/
theorem older_runs_irrelevant (ρ : Rule) (pre post : List Run) (d : Run)
    (hd : ρ.completed d = true) : owning ρ (pre ++ d :: post) = owning ρ (pre ++ [d]) := by
  induction pre with
  | nil => simp [owning, hd]
  | cons r t ih =>
    cases hc : ρ.completed r <;> simp [owning, hc, ih]

/-- An unheld declaration is a declaration: the newest run is always an owning run. -/
theorem unheld_owned (ρ : Rule) (f : Run → Bool) (rs : List Run) (h : unheld ρ f rs = true) :
    ownAny ρ f rs = true := by
  cases rs with
  | nil => simp [unheld] at h
  | cons n t =>
    simp [unheld] at h
    cases hc : ρ.completed n
    · simp [hold ρ f n t hc, h.2]
    · simp [withdraw ρ f n t hc, h.2]

/-! ### Agreement with Kernel.lean

`KRun`, `kOwning` and `kOwned` repeat `Run`, `owning` and `owned` of Kernel.lean word for word,
so this file checks alone. -/

structure KRun where
  status : Status
  declares : List Nat

def kOwning : List KRun → List KRun
  | [] => []
  | r :: rest => if r.status == .done then [r] else r :: kOwning rest

def kOwned (e : Nat) (rs : List KRun) : Bool := (kOwning rs).any (·.declares.contains e)

/-- The Kernel's run: the body's effects and the reached scopes' effects together. -/
def Run.toK (r : Run) : KRun := ⟨r.status, r.effects ++ r.fixed⟩

/-- Under the rule as written, this file's ownership is the Kernel's, so the Kernel's
theorems are the `sql` instances of the ones above. -/
theorem sql_agrees_with_kernel (rs : List Run) (e : Nat) :
    owns sql rs e = kOwned e (rs.map Run.toK) := by
  induction rs with
  | nil => rfl
  | cons r t ih =>
    have hn : r.names e = (r.toK).declares.contains e := by
      simp [Run.names, Run.toK]
    cases hd : r.status == .done
    · have hc : sql.completed r = false := by simpa [sql, Run.isDone] using hd
      have := hold sql (·.names e) r t hc
      simp only [owns] at ih ⊢
      rw [this, ih, hn]
      simp [kOwned, kOwning, Run.toK, hd]
    · have hc : sql.completed r = true := by simpa [sql, Run.isDone] using hd
      have := withdraw sql (·.names e) r t hc
      simp only [owns]
      rw [this, hn]
      simp [kOwned, kOwning, Run.toK, hd]

/-! ## The case tree: `cases`, `orphaned` -/

/-- The database at one timestamp. `ids` is every case ID that has a row anywhere.
`root`: a row of a case relation or a `start` fact names the case (02_cases.sql:237, :268-270).
`finished`: its case seal is sealed (`finished`, :53-56, the arm at :277-278).
`cancelled`: a `cancel` fact names it (:283-284).
`pastGate e`: `effect_state` has `e` as admitted, attempting or confirmed, it compensates
nothing and is not retired (:288-290). -/
structure World where
  ids : List Nat
  runs : Nat → List Run
  root : Nat → Bool
  finished : Nat → Bool
  cancelled : Nat → Bool
  pastGate : Nat → Bool

/-- A case that exists with no parent: sourced by a relation, a fact or its own seal, and not
cancelled. -/
def World.base (w : World) (c : Nat) : Bool := !w.cancelled c && (w.root c || w.finished c)

/-- `found` (views/02_cases.sql:280-285) after `n` rounds of the recursion, for a parent-child
relation `D`: a base case, or a case some case found a round earlier declares, unless
cancelled (the child arm, :272-275). -/
def liveN (w : World) (D : Nat → Nat → Bool) : Nat → Nat → Bool
  | 0, c => w.base c
  | n + 1, c => w.base c || (!w.cancelled c && w.ids.any fun p => liveN w D n p && D p c)

/-- `found`: the least fixpoint, the union of the rounds. -/
def Live (w : World) (D : Nat → Nat → Bool) (c : Nat) : Prop := ∃ n, liveN w D n c = true

/-- The child arm's join: `p` has a declaration of child `c`, held or not. -/
def childRel (ρ : Rule) (w : World) (p c : Nat) : Bool := declaresChild ρ (w.runs p) c
/-- `declarations` of kind `effect`: case `c` has a declaration of `e`, held or not. -/
def ownRel (ρ : Rule) (w : World) (c e : Nat) : Bool := owns ρ (w.runs c) e

/-- `orphaned` (views/02_cases.sql:286-294) over the cases found within `n` rounds. -/
def orphanedN (w : World) (D O : Nat → Nat → Bool) (n e : Nat) : Bool :=
  w.pastGate e && w.ids.all fun c => !(liveN w D n c && O c e)

/-- `orphaned` at the fixpoint: past the gate, and no found case has a declaration of it. -/
def Orphaned (w : World) (D O : Nat → Nat → Bool) (e : Nat) : Prop :=
  w.pastGate e = true ∧ ∀ c ∈ w.ids, Live w D c → O c e = false

theorem liveN_of_base (w : World) (D : Nat → Nat → Bool) (n c : Nat) (h : w.base c = true) :
    liveN w D n c = true := by
  cases n <;> simp [liveN, h]

theorem liveN_step (w : World) (D : Nat → Nat → Bool) (n c : Nat) :
    liveN w D (n + 1) c = true ↔
      w.base c = true ∨ ((!w.cancelled c) = true ∧ ∃ p ∈ w.ids, liveN w D n p = true ∧ D p c = true) := by
  simp only [liveN, Bool.or_eq_true, Bool.and_eq_true, List.any_eq_true]

theorem liveN_succ (w : World) (D : Nat → Nat → Bool) (n : Nat) :
    ∀ c, liveN w D n c = true → liveN w D (n + 1) c = true := by
  induction n with
  | zero => intro c h; exact liveN_of_base w D 1 c (by simpa [liveN] using h)
  | succ n ih =>
    intro c h
    simp only [liveN, Bool.or_eq_true, Bool.and_eq_true, List.any_eq_true] at h
    rcases h with hb | ⟨hc, p, hp, hl, hd⟩
    · exact liveN_of_base w D _ c hb
    · have := ih p hl
      rw [liveN_step]
      exact Or.inr ⟨hc, p, hp, this, hd⟩

/-- More rounds find more cases. -/
theorem liveN_mono (w : World) (D : Nat → Nat → Bool) (n m c : Nat) (h : n ≤ m)
    (hl : liveN w D n c = true) : liveN w D m c = true := by
  induction h with
  | refl => exact hl
  | step _ ih => exact liveN_succ w D _ c ih

/-- A larger parent-child relation finds more cases. -/
theorem liveN_rel_mono (w : World) (D D' : Nat → Nat → Bool)
    (h : ∀ p c, D p c = true → D' p c = true) (n : Nat) :
    ∀ c, liveN w D n c = true → liveN w D' n c = true := by
  induction n with
  | zero => intro c hl; simpa [liveN] using hl
  | succ n ih =>
    intro c hl
    simp only [liveN, Bool.or_eq_true, Bool.and_eq_true, List.any_eq_true] at hl ⊢
    rcases hl with hb | ⟨hc, p, hp, hl, hd⟩
    · exact Or.inl hb
    · exact Or.inr ⟨hc, p, hp, ih p hl, h p c hd⟩

/-- A chain of at most `n` declarations from a base case down to `c`, no link cancelled. -/
inductive Chain (w : World) (D : Nat → Nat → Bool) : Nat → Nat → Prop
  | base {n c : Nat} : w.base c = true → Chain w D n c
  | step {n p c : Nat} : p ∈ w.ids → Chain w D n p → D p c = true → w.cancelled c = false →
      Chain w D (n + 1) c

/-- The depth bound. Round `n` of `found` holds exactly the cases at most `n` declarations
below a base case. With `n = 64` this is the bound `ancestors` puts on depth
(views/02_cases.sql:301-313): every statement below about `liveN w D n` holds for the tree cut
at any depth, and the statements about `Live` hold for the whole tree. -/
theorem liveN_iff_chain (w : World) (D : Nat → Nat → Bool) (n : Nat) :
    ∀ c, liveN w D n c = true ↔ Chain w D n c := by
  induction n with
  | zero =>
    intro c
    constructor
    · intro h; exact Chain.base (by simpa [liveN] using h)
    · intro h; cases h with
      | base hb => simpa [liveN] using hb
  | succ n ih =>
    intro c
    simp only [liveN, Bool.or_eq_true, Bool.and_eq_true, List.any_eq_true]
    constructor
    · intro h
      rcases h with hb | ⟨hc, p, hp, hl, hd⟩
      · exact Chain.base hb
      · exact Chain.step hp ((ih p).mp hl) hd (by simpa using hc)
    · intro h
      cases h with
      | base hb => exact Or.inl hb
      | step hp hch hd hc => exact Or.inr ⟨by simpa using hc, _, hp, (ih _).mpr hch, hd⟩

/-- If round `k + 1` finds no case of `ids` that round `k` did not, the recursion has stopped:
`found` is round `k + 1`. This turns a finite check into a statement about the fixpoint. -/
theorem live_iff_stage (w : World) (D : Nat → Nat → Bool) (k : Nat)
    (hk : ∀ p ∈ w.ids, liveN w D (k + 1) p = true → liveN w D k p = true) (c : Nat) :
    Live w D c ↔ liveN w D (k + 1) c = true := by
  have stable : ∀ m, ∀ p ∈ w.ids, liveN w D (k + m) p = true → liveN w D k p = true := by
    intro m
    induction m with
    | zero => intro p _ h; exact h
    | succ m ih =>
      intro p hp h
      apply hk p hp
      have h' : liveN w D (k + m + 1) p = true := h
      simp only [liveN, Bool.or_eq_true, Bool.and_eq_true, List.any_eq_true] at h' ⊢
      rcases h' with hb | ⟨hc, q, hq, hl, hd⟩
      · exact Or.inl hb
      · exact Or.inr ⟨hc, q, hq, ih q hq hl, hd⟩
  constructor
  · rintro ⟨n, hn⟩
    cases n with
    | zero => exact liveN_of_base w D _ c (by simpa [liveN] using hn)
    | succ n =>
      simp only [liveN, Bool.or_eq_true, Bool.and_eq_true, List.any_eq_true] at hn ⊢
      rcases hn with hb | ⟨hc, q, hq, hl, hd⟩
      · exact Or.inl hb
      · refine Or.inr ⟨hc, q, hq, ?_, hd⟩
        rcases Nat.le_total n k with hle | hle
        · exact liveN_mono w D n k q hle hl
        · obtain ⟨m, rfl⟩ := Nat.exists_eq_add_of_le hle
          exact stable m q hq hl
  · intro h; exact ⟨k + 1, h⟩

/-- `orphaned` at the fixpoint is `orphaned` in every round. -/
theorem orphaned_iff_all_rounds (w : World) (D O : Nat → Nat → Bool) (e : Nat) :
    Orphaned w D O e ↔ ∀ n, orphanedN w D O n e = true := by
  simp only [Orphaned, orphanedN, Live, Bool.and_eq_true, List.all_eq_true]
  constructor
  · rintro ⟨hp, h⟩ n
    refine ⟨hp, fun c hc => ?_⟩
    cases hl : liveN w D n c
    · simp
    · simp [h c hc ⟨n, hl⟩]
  · intro h
    refine ⟨(h 0).1, ?_⟩
    rintro c hc ⟨n, hl⟩
    have := (h n).2 c hc
    simpa [hl] using this

/-- K3 across the tree, sound and complete, for any rule: an effect is in `orphaned` exactly
when it is past the gate and every found case, parent or child, either never names it in a
retained run or has a completed run that omits it with every newer run omitting it too. -/
theorem orphaned_iff (ρ : Rule) (w : World) (e : Nat) :
    Orphaned w (childRel ρ w) (ownRel ρ w) e ↔
      w.pastGate e = true ∧ ∀ c ∈ w.ids, Live w (childRel ρ w) c →
        (∀ r ∈ w.runs c, r.names e = false) ∨
        ∃ pre d post, w.runs c = pre ++ d :: post ∧ ρ.completed d = true ∧ d.names e = false ∧
          ∀ r ∈ pre, r.names e = false := by
  simp only [Orphaned, ownRel, owns]
  constructor
  · rintro ⟨hp, h⟩
    exact ⟨hp, fun c hc hl => (unowned_iff ρ (·.names e) (w.runs c)).mp (h c hc hl)⟩
  · rintro ⟨hp, h⟩
    exact ⟨hp, fun c hc hl => (unowned_iff ρ (·.names e) (w.runs c)).mpr (h c hc hl)⟩

/-- A case exists exactly when it is a base case or a found case has a declaration of it,
held or not, and it is not cancelled. The child half of K3: a held child declaration keeps
the child alive. -/
theorem live_iff (w : World) (D : Nat → Nat → Bool) (c : Nat) :
    Live w D c ↔ w.base c = true ∨
      (w.cancelled c = false ∧ ∃ p ∈ w.ids, Live w D p ∧ D p c = true) := by
  constructor
  · rintro ⟨n, hn⟩
    cases n with
    | zero => exact Or.inl (by simpa [liveN] using hn)
    | succ n =>
      simp only [liveN, Bool.or_eq_true, Bool.and_eq_true, List.any_eq_true] at hn
      rcases hn with hb | ⟨hc, p, hp, hl, hd⟩
      · exact Or.inl hb
      · exact Or.inr ⟨by simpa using hc, p, hp, ⟨n, hl⟩, hd⟩
  · rintro (hb | ⟨hc, p, hp, ⟨n, hl⟩, hd⟩)
    · exact ⟨0, by simpa [liveN] using hb⟩
    · refine ⟨n + 1, ?_⟩
      simp only [liveN, Bool.or_eq_true, Bool.and_eq_true, List.any_eq_true]
      exact Or.inr ⟨by simpa using hc, p, hp, hl, hd⟩

/-! ### Hold across the tree -/

/-- Case `p` records one more run. -/
def World.record (w : World) (p : Nat) (r : Run) : World :=
  { w with runs := fun c => if c = p then r :: w.runs c else w.runs c }

theorem liveN_record (w : World) (p : Nat) (r : Run) (D : Nat → Nat → Bool) (n : Nat) :
    ∀ c, liveN (w.record p r) D n c = liveN w D n c := by
  induction n with
  | zero => intro c; rfl
  | succ n ih =>
    intro c
    simp only [liveN, ih]
    rfl

theorem record_grows (ρ : Rule) (w : World) (p : Nat) (r : Run) (hr : ρ.completed r = false)
    (f : Run → Bool) (c : Nat) (h : ownAny ρ f (w.runs c) = true) :
    ownAny ρ f ((w.record p r).runs c) = true := by
  by_cases hc : c = p
  · simp [World.record, hc, hold ρ f r _ hr]
    right
    rw [← hc]; exact h
  · simpa [World.record, hc] using h

/-- K3 hold across the tree, for any rule: a run that is not completed, recorded by any case
at any depth, orphans nothing. It withdraws no effect of its own case, and it drops no child,
so every effect owned below it stays owned. Kernel `hold_keeps`, for the whole tree. -/
theorem tree_hold (ρ : Rule) (w : World) (p : Nat) (r : Run) (hr : ρ.completed r = false)
    (e : Nat)
    (h : Orphaned (w.record p r) (childRel ρ (w.record p r)) (ownRel ρ (w.record p r)) e) :
    Orphaned w (childRel ρ w) (ownRel ρ w) e := by
  obtain ⟨hp, ho⟩ := h
  refine ⟨hp, fun c hc hl => ?_⟩
  have hl' : Live (w.record p r) (childRel ρ (w.record p r)) c := by
    obtain ⟨n, hn⟩ := hl
    refine ⟨n, ?_⟩
    rw [liveN_record]
    exact liveN_rel_mono w _ _
      (fun q k hd => record_grows ρ w p r hr (·.spawns k) q hd) n c hn
  have hno := ho c hc hl'
  cases hown : ownRel ρ w c e
  · rfl
  · have := record_grows ρ w p r hr (·.names e) c hown
    simp only [ownRel, owns] at hno
    rw [hno] at this
    cases this

/-! ## Settled cases and the gate: `unsettled`, `valid_intents`, `held_effects` -/

/-- A declaration of child `c` that settles it (views/03_current.sql:258-262): not held, so made
by `p`'s newest run and that run did not fail, and the run is not in `rollback`. -/
def commitsChild (w : World) (p c : Nat) : Bool :=
  match w.runs p with
  | [] => false
  | n :: _ => n.status != .failed && !n.rolledBack && n.spawns c

/-- `settled` inside `unsettled` (views/03_current.sql:253-263): the same recursion as `found`,
over settling declarations. -/
def settledN (w : World) : Nat → Nat → Bool := liveN w (commitsChild w)
def Settled (w : World) (c : Nat) : Prop := Live w (commitsChild w) c

/-- A settling declaration is a declaration under every rule here. -/
theorem commitsChild_declares (ρ : Rule) (w : World) (p c : Nat)
    (h : commitsChild w p c = true) : childRel ρ w p c = true := by
  unfold commitsChild at h
  unfold childRel declaresChild
  cases hr : w.runs p with
  | nil => simp [hr] at h
  | cons n t =>
    simp [hr] at h
    cases hc : ρ.completed n
    · simp [hold ρ _ n t hc, h.2]
    · simp [withdraw ρ _ n t hc, h.2]

/-- A settled case exists. So `unsettled` (03_current.sql:264-266) is `Live` and not `Settled`. -/
theorem settled_live (ρ : Rule) (w : World) (c : Nat) (h : Settled w c) :
    Live w (childRel ρ w) c := by
  obtain ⟨n, hn⟩ := h
  exact ⟨n, liveN_rel_mono w _ _ (commitsChild_declares ρ w) n c hn⟩

/-- A settled case that is not a base case has a settled parent whose newest run, neither
failed nor rolled back, declares it. Applied again and again this walks up to a base case:
every case on the way is settled. -/
theorem settled_parent (w : World) (c : Nat) (h : Settled w c) :
    w.base c = true ∨ ∃ p ∈ w.ids, Settled w p ∧ commitsChild w p c = true := by
  rcases (live_iff w (commitsChild w) c).mp h with hb | ⟨_, p, hp, hs, hd⟩
  · exact Or.inl hb
  · exact Or.inr ⟨p, hp, hs, hd⟩

/-- Unsettled goes down the tree: a case that is not a base case, every settling parent of
which is unsettled, is unsettled. -/
theorem unsettled_below (w : World) (c : Nat) (hb : w.base c = false)
    (hp : ∀ p ∈ w.ids, commitsChild w p c = true → ¬ Settled w p) : ¬ Settled w c := by
  intro h
  rcases settled_parent w c h with hb' | ⟨p, hpi, hs, hd⟩
  · rw [hb] at hb'; cases hb'
  · exact hp p hpi hd hs

def newest (w : World) (c : Nat) (f : Run → Bool) : Bool :=
  match w.runs c with
  | [] => false
  | n :: _ => f n

/-- An effect intent of `valid_intents` (views/03_current.sql:241-244) over `live_intents`
(views/02_cases.sql:337-353). Either the newest run of a found case declares it in its body,
did not fail and is not rolled back, or some owning run of a found case, held or not, reaches
a sealed scope that declared it. The second kind is `fixed`, and `valid_intents` keeps it
whatever `rollback` says. -/
def ValidIntent (ρ : Rule) (w : World) (e : Nat) : Prop :=
  ∃ c ∈ w.ids, Live w (childRel ρ w) c ∧
    (newest w c (fun n => n.status != .failed && !n.rolledBack && n.effects.contains e) = true ∨
     ownAny ρ (·.fixed.contains e) (w.runs c) = true)

/-- Not in `held_effects` (views/05_gate.sql:83-90), for an effect some case declares: a found,
settled case has a declaration of it that is not held. -/
def Unheld (ρ : Rule) (w : World) (e : Nat) : Prop :=
  ∃ c ∈ w.ids, Live w (childRel ρ w) c ∧ Settled w c ∧ unheld ρ (·.names e) (w.runs c) = true

/-- The ownership conjuncts of `admissible` (views/05_gate.sql:127-132). -/
def GateOpen (ρ : Rule) (w : World) (e : Nat) : Prop := ValidIntent ρ w e ∧ Unheld ρ w e

/-- K4, the admission half, for the whole tree and any rule: an effect every declaration of
which is held, or is of an unsettled case, does not pass the gate. -/
theorem held_never_admits (ρ : Rule) (w : World) (e : Nat)
    (h : ∀ c ∈ w.ids, Settled w c → unheld ρ (·.names e) (w.runs c) = false) :
    ¬ GateOpen ρ w e := by
  rintro ⟨_, c, hc, _, hs, hu⟩
  rw [h c hc hs] at hu
  cases hu

/-- Finding 1, the admission half, under the fixed rule: an effect that passes the gate has a
settled owner whose newest run names it, did not fail and is not rolled back. With
`settled_parent`, so does every case between that owner and a base case. -/
theorem fix_gate_needs_valid_owner (w : World) (e : Nat) (h : GateOpen fix w e) :
    ∃ c ∈ w.ids, Settled w c ∧ ∃ n rest, w.runs c = n :: rest ∧
      n.status ≠ .failed ∧ n.rolledBack = false ∧ n.names e = true := by
  obtain ⟨_, c, hc, _, hs, hu⟩ := h
  refine ⟨c, hc, hs, ?_⟩
  cases hr : w.runs c with
  | nil => simp [hr, unheld] at hu
  | cons n t =>
    simp [hr, unheld, fix] at hu
    exact ⟨n, t, rfl, hu.1.1, hu.1.2, hu.2⟩

/-! ## Finding 1: an invalid done run withdraws -/

/-- One root case. Run 7 is done and declared effect 7, which is confirmed. Run 8 read a flag
that has flipped back: it is done, omits the effect, and is in `rollback` from the instant it
is recorded. No recheck ever saw it valid, so it has no `accepted_runs` row. -/
def w1 : World where
  ids := [0]
  runs := fun
    | 0 => [{ status := .done, rolledBack := true, accepted := false },
            { status := .done, effects := [7] }]
    | _ => []
  root := fun c => c == 0
  finished := fun _ => false
  cancelled := fun _ => false
  pastGate := fun e => e == 7

/-- Counterexample against the views as written (safety review, finding 2, undo trace): the
confirmed effect is in `orphaned` while the only run that omits it is rolled back. Its `undo:`
case is a root, so nothing but the undo action's settle window stands before the reversal. -/
theorem sql_invalid_done_run_withdraws :
    newest w1 0 (fun n => n.isDone && n.rolledBack) = true ∧
    Orphaned w1 (childRel sql w1) (ownRel sql w1) 7 := by
  refine ⟨by decide, by decide, ?_⟩
  intro c hc hl
  clear hl
  revert c
  decide

/-- The same database under the fixed rule: the case still owns the effect, so it is no
orphan and no undo case exists. -/
theorem fix_invalid_done_run_holds : ¬ Orphaned w1 (childRel fix w1) (ownRel fix w1) 7 := by
  rintro ⟨_, h⟩
  have := h 0 (by decide) ⟨0, by decide⟩
  revert this
  decide

/-- The general statement behind it: under the fixed rule a run that is not accepted, done
or not, withdraws nothing. Whatever the case owned before the run, it owns after. -/
theorem fix_unaccepted_holds (f : Run → Bool) (r : Run) (rs : List Run)
    (h : r.accepted = false) (ho : ownAny fix f rs = true) : ownAny fix f (r :: rs) = true := by
  have hc : fix.completed r = false := by simp [fix, h]
  simp [hold fix f r rs hc, ho]

/-- Finding 1, the property, across the tree: under the fixed rule, if an effect is an orphan
and a retained run of a found case names it, then a newer run of that case that is accepted,
and done or a timed wait, omits it, and so does every run after that one. An orphan has no owner, held ones
included, that an accepted decision has not overridden. -/
theorem fix_orphan_only_if_decided (w : World) (e : Nat)
    (h : Orphaned w (childRel fix w) (ownRel fix w) e)
    (c : Nat) (hc : c ∈ w.ids) (hl : Live w (childRel fix w) c)
    (r : Run) (hr : r ∈ w.runs c) (hn : r.names e = true) :
    ∃ pre d post, w.runs c = pre ++ d :: post ∧ (d.isDone = true ∨ d.timedWait = true) ∧
      d.accepted = true ∧ d.names e = false ∧ (∀ x ∈ pre, x.names e = false) ∧ r ∈ post := by
  have hu : ownAny fix (·.names e) (w.runs c) = false := h.2 c hc hl
  obtain ⟨pre, d, post, he, hd, hfd, hpre, hin⟩ :=
    unowned_only_if_overridden fix (·.names e) (w.runs c) hu r hr hn
  simp only [fix, Bool.and_eq_true, Bool.or_eq_true] at hd
  exact ⟨pre, d, post, he, hd.2, hd.1, hfd, hpre, hin⟩

/-- One root case whose only run is done, rolled back, and reaches a sealed step that declared
effect 7. -/
def w1Fixed : World where
  ids := [0]
  runs := fun
    | 0 => [{ status := .done, rolledBack := true, accepted := false, fixed := [7] }]
    | _ => []
  root := fun c => c == 0
  finished := fun _ => false
  cancelled := fun _ => false
  pastGate := fun _ => false

/-- Counterexample against the views as written (safety review, finding 2, admission trace): the
effect of a sealed scope passes every ownership conjunct of the gate while the newest run of
its only owner is rolled back. `valid_intents` keeps it because it is `fixed`, and
`held_effects` lets it through because `held` reads the run's status alone. -/
theorem sql_fixed_effect_admitted_for_invalid_run :
    newest w1Fixed 0 (fun n => n.rolledBack) = true ∧ GateOpen sql w1Fixed 7 := by
  refine ⟨by decide, ?_, ?_⟩
  · exact ⟨0, by decide, ⟨0, by decide⟩, Or.inr (by decide)⟩
  · exact ⟨0, by decide, ⟨0, by decide⟩, ⟨0, by decide⟩, by decide⟩

/-- Under the fixed rule the gate is closed on that database. -/
theorem fix_fixed_effect_waits : ¬ GateOpen fix w1Fixed 7 := by
  intro h
  obtain ⟨c, hc, _, n, rest, hr, _, hrb, _⟩ := fix_gate_needs_valid_owner w1Fixed 7 h
  have hc0 : c = 0 := by simpa [w1Fixed] using hc
  subst hc0
  simp [w1Fixed] at hr
  rw [← hr.1] at hrb
  cases hrb

/-- A root parent (case 0) and its child (case 1). The parent's run 1 declared the child. Its
run 2 is done, omits the child, and is rolled back. The child's one run declared effect 7,
which is confirmed. -/
def w1Child : World where
  ids := [0, 1]
  runs := fun
    | 0 => [{ status := .done, rolledBack := true, accepted := false },
            { status := .done, children := [1] }]
    | 1 => [{ status := .done, effects := [7] }]
    | _ => []
  root := fun c => c == 0
  finished := fun _ => false
  cancelled := fun _ => false
  pastGate := fun e => e == 7

/-- Counterexample against the views as written, one level down: the rolled back parent run
removes the child from `cases`, and the child's confirmed effect is in `orphaned`. -/
theorem sql_invalid_parent_run_drops_child :
    ¬ Live w1Child (childRel sql w1Child) 1 ∧
    Orphaned w1Child (childRel sql w1Child) (ownRel sql w1Child) 7 := by
  have hk : ∀ p ∈ w1Child.ids, liveN w1Child (childRel sql w1Child) 1 p = true →
      liveN w1Child (childRel sql w1Child) 0 p = true := by decide
  have hdead : ¬ Live w1Child (childRel sql w1Child) 1 := by
    rw [live_iff_stage w1Child _ 0 hk]
    decide
  refine ⟨hdead, by decide, ?_⟩
  intro c hc hl
  have hc' : c = 0 ∨ c = 1 := by simpa [w1Child] using hc
  rcases hc' with rfl | rfl
  · decide
  · exact absurd hl hdead

/-- Under the fixed rule the child exists and owns its effect. -/
theorem fix_invalid_parent_run_keeps_child :
    Live w1Child (childRel fix w1Child) 1 ∧
    ¬ Orphaned w1Child (childRel fix w1Child) (ownRel fix w1Child) 7 := by
  have hl : Live w1Child (childRel fix w1Child) 1 := ⟨1, by decide⟩
  refine ⟨hl, ?_⟩
  rintro ⟨_, h⟩
  have := h 1 (by decide) hl
  revert this
  decide

/-- One root case. Run 7 declared effect 7. Run 8 was done and rolled back from the instant it
was recorded, and omitted the effect. Run 9, the re-run, is pending before it reaches the
effect. Run 8 is no longer the newest run, so it is not in `rollback`. -/
def w1Later : World where
  ids := [0]
  runs := fun
    | 0 => [{ status := .pending },
            { status := .done, rolledBack := false, accepted := false },
            { status := .done, effects := [7] }]
    | _ => []
  root := fun c => c == 0
  finished := fun _ => false
  cancelled := fun _ => false
  pastGate := fun e => e == 7

/-- Counterexample against the candidate fix that only reads `rollback` in `owning_runs`: once
the re-run is recorded and suspends, the run that was never valid is the newest done run, and
it withdraws. The views cannot tell it from a run that was valid until it was superseded.
That is why the fixed rule needs `accepted_runs`. -/
theorem views_only_fix_forgets :
    Orphaned w1Later (childRel viewsOnly w1Later) (ownRel viewsOnly w1Later) 7 ∧
    ¬ Orphaned w1Later (childRel fix w1Later) (ownRel fix w1Later) 7 := by
  refine ⟨⟨by decide, ?_⟩, ?_⟩
  · intro c hc hl
    clear hl
    revert c
    decide
  · rintro ⟨_, h⟩
    have := h 0 (by decide) ⟨0, by decide⟩
    revert this
    decide

/-- `stale_runs` must follow the rule. As written it keeps the runs since the newest done run
(views/06_operations.sql:101-104). Under the fixed rule a done run that is not accepted bounds
nothing, so the run before it still owns: here the older run is stale as written, and
deleting it withdraws effect 7. `older_runs_irrelevant` gives the bound that is safe: the
newest completed run, which under `fix` is the newest accepted run that is done or a timed wait. -/
theorem stale_runs_must_follow_rule :
    ∃ (newer older : Run), newer.isDone = true ∧
      owns fix [newer, older] 7 = true ∧ owns fix [newer] 7 = false :=
  ⟨{ status := .done, accepted := false }, { status := .done, effects := [7] }, by decide⟩

/-! ## Finding 2 (K4): no undo for an unsettled cell -/

/-- The recheck that may write an `accepted_runs` row for the newest run of case `c`: the run
is done and not in `rollback`, and the case is settled. -/
def Acceptable (w : World) (c : Nat) : Prop :=
  Settled w c ∧ newest w c (fun n => n.isDone && !n.rolledBack) = true

/-- `effect_declarers` (views/02_cases.sql:208-212) over the retained runs. -/
def declaredBy (w : World) (e c : Nat) : Bool := (w.runs c).any (·.names e)

/-- The `undo:` arm of `cases` as written (views/02_cases.sql:253-266), without its ordering
clause, which Undo.lean treats: the effect is an orphan. `pastGate` stands for "confirmed,
with a declared undo". The undo case is a root, so it is settled and its effect passes the
ownership conjuncts of the gate. -/
def UndoSql (w : World) (e : Nat) : Prop := Orphaned w (childRel sql w) (ownRel sql w) e

/-- The fixed arm. The effect is an orphan under the fixed rule, and every found case that
declared it is settled with a newest run that is not rolled back. `decl e c` is the stored
relation "case `c` declared effect `e`" (the table `effect_declarers` of Undo.lean). -/
def UndoFix (decl : Nat → Nat → Bool) (w : World) (e : Nat) : Prop :=
  Orphaned w (childRel fix w) (ownRel fix w) e ∧
  ∀ c ∈ w.ids, decl e c = true → Live w (childRel fix w) c →
    Settled w c ∧ newest w c (fun n => n.rolledBack) = false

/-- A root parent (case 0) and its child (case 1). A key both read changed: the parent's run
is rolled back, so the child is unsettled. The child ran again: its run 2 is done, valid on
its own reads, and omits effect 7, which its run 1 declared and which is confirmed. Run 2 was
never the newest run of a settled case, so it has no `accepted_runs` row. -/
def w2 : World where
  ids := [0, 1]
  runs := fun
    | 0 => [{ status := .done, rolledBack := true, children := [1] }]
    | 1 => [{ status := .done, accepted := false },
            { status := .done, effects := [7] }]
    | _ => []
  root := fun c => c == 0
  finished := fun _ => false
  cancelled := fun _ => false
  pastGate := fun e => e == 7

theorem w2_child_unsettled : ¬ Settled w2 1 := by
  have hno : ∀ p ∈ w2.ids, commitsChild w2 p 1 = false := by decide
  exact unsettled_below w2 1 (by decide) (fun p hp h => by rw [hno p hp] at h; cases h)

/-- Counterexample against the views as written (safety review, finding 3): the child exists,
is unsettled because its parent is re-deciding, and the effect it dropped gets an undo case. -/
theorem sql_undoes_for_unsettled_child :
    Live w2 (childRel sql w2) 1 ∧ ¬ Settled w2 1 ∧ UndoSql w2 7 := by
  refine ⟨⟨1, by decide⟩, w2_child_unsettled, by decide, ?_⟩
  intro c hc hl
  clear hl
  revert c
  decide

/-- The child's run could not have been accepted in that database. -/
theorem w2_child_not_acceptable : ¬ Acceptable w2 1 := fun h => w2_child_unsettled h.1

/-- Under the fixed rule the unsettled child still owns the effect: no orphan, no undo. -/
theorem fix_holds_for_unsettled_child (decl : Nat → Nat → Bool) : ¬ UndoFix decl w2 7 := by
  rintro ⟨⟨_, h⟩, _⟩
  have := h 1 (by decide) ⟨1, by decide⟩
  revert this
  decide

/-- Finding 2, the property: when the fixed arm admits an undo of `e`, every found case that
declared `e` is settled and its newest run is not rolled back. -/
theorem fix_undo_needs_settled_declarers (decl : Nat → Nat → Bool) (w : World) (e : Nat)
    (h : UndoFix decl w e) (c : Nat) (hc : c ∈ w.ids) (hd : decl e c = true)
    (hl : Live w (childRel fix w) c) :
    Settled w c ∧ newest w c (fun n => n.rolledBack) = false :=
  h.2 c hc hd hl

/-- No undo is admitted while an ancestor is unsettled. If a found case declared `e`, is not
a base case, and every parent whose newest run settles it is unsettled, the fixed arm admits
no undo of `e`. By `unsettled_below` the hypothesis passes down any number of levels. -/
theorem fix_no_undo_under_unsettled_ancestor (decl : Nat → Nat → Bool) (w : World) (e : Nat)
    (c : Nat) (hc : c ∈ w.ids) (hd : decl e c = true) (hl : Live w (childRel fix w) c)
    (hb : w.base c = false)
    (hp : ∀ p ∈ w.ids, commitsChild w p c = true → ¬ Settled w p) : ¬ UndoFix decl w e :=
  fun h => unsettled_below w c hb hp (h.2 c hc hd hl).1

/-- And when it does admit one, each declarer hangs from a base case by a chain of
declarations, each made by a newest run that neither failed nor is rolled back. -/
theorem fix_undo_declarer_chain (decl : Nat → Nat → Bool) (w : World) (e : Nat)
    (h : UndoFix decl w e) (c : Nat) (hc : c ∈ w.ids) (hd : decl e c = true)
    (hl : Live w (childRel fix w) c) : ∃ n, Chain w (commitsChild w) n c := by
  obtain ⟨n, hn⟩ := (h.2 c hc hd hl).1
  exact ⟨n, (liveN_iff_chain w _ n c).mp hn⟩

end MzAgents.Ownership
