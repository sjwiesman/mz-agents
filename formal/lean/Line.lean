/-! Later requests never delay an earlier one.

    Requests are numbered by their place in line. Each takes from pools with
    fixed limits, waits when a pool is short and reserves while it waits. The
    theorem compares a line of n requests with the same line cut off after
    the first m. Everybody in the shorter line is granted at the same cut. -/

namespace MzAgents.Line

def total : Nat → (Nat → Nat) → Nat
  | 0, _ => 0
  | n + 1, f => total n f + f n

theorem total_le {f g : Nat → Nat} : ∀ n, (∀ j, j < n → f j ≤ g j) → total n f ≤ total n g
  | 0, _ => Nat.le_refl _
  | n + 1, h => Nat.add_le_add (total_le n fun j hj => h j (by omega)) (h n (by omega))

theorem total_congr {f g : Nat → Nat} (n : Nat) (h : ∀ j, j < n → f j = g j) : total n f = total n g :=
  Nat.le_antisymm (total_le n fun j hj => Nat.le_of_eq (h j hj))
    (total_le n fun j hj => Nat.le_of_eq (h j hj).symm)

theorem total_add (f g : Nat → Nat) : ∀ n, total n (fun j => f j + g j) = total n f + total n g
  | 0 => rfl
  | n + 1 => by simp only [total, total_add f g n]; omega

theorem total_mono (f : Nat → Nat) (m n : Nat) (h : m ≤ n) : total m f ≤ total n f := by
  induction n with
  | zero => have : m = 0 := by omega
            subst this; exact Nat.le_refl _
  | succ n ih =>
    by_cases e : m = n + 1
    · subst e; exact Nat.le_refl _
    · have := ih (by omega); simp only [total]; omega

/-- The rows behind m either add nothing or one of them is positive. -/
theorem total_tail (f : Nat → Nat) (m n : Nat) (h : m ≤ n) :
    total n f = total m f ∨ ∃ j, m ≤ j ∧ j < n ∧ 0 < f j := by
  induction n with
  | zero => have : m = 0 := by omega
            subst this; exact .inl rfl
  | succ n ih =>
    by_cases e : m = n + 1
    · subst e; exact .inl rfl
    · by_cases p : 0 < f n
      · exact .inr ⟨n, by omega, by omega, p⟩
      · cases ih (by omega) with
        | inl same => left; simp only [total]; omega
        | inr found => obtain ⟨j, a, b, c⟩ := found; exact .inr ⟨j, a, by omega, c⟩

/-- Everything ahead of k, followed by k itself. -/
def upto (k c : Nat) (f : Nat → Nat) (j : Nat) : Nat :=
  if j < k then f j else if j = k then c else 0

theorem total_upto (k c : Nat) (f : Nat → Nat) (n : Nat) (h : k < n) :
    total n (upto k c f) = total k f + c := by
  have ahead : total k (upto k c f) = total k f :=
    total_congr k fun j hj => by simp [upto, hj]
  have through : total (k + 1) (upto k c f) = total k f + c := by
    simp only [total, ahead]; simp [upto]
  cases total_tail (upto k c f) (k + 1) n (by omega) with
  | inl same => rw [same, through]
  | inr found =>
    obtain ⟨j, a, _, p⟩ := found
    simp [upto, show ¬ j < k by omega, show ¬ j = k by omega] at p

/-- A request takes `need` from each pool. After d cuts it still uses `left`,
    of which `kept` never comes back. A report can shrink what is left but
    cannot raise it. -/
structure Work where
  need : Nat → Nat → Nat
  arrival : Nat → Nat
  limit : Nat → Nat
  left : Nat → Nat → Nat → Nat
  kept : Nat → Nat → Nat → Nat
  ordered : ∀ i j, i ≤ j → arrival i ≤ arrival j
  whole : ∀ i d a, left i d a ≤ need i a
  shrinks : ∀ i d e a, d ≤ e → left i e a ≤ left i d a
  grows : ∀ i d e a, d ≤ e → kept i d a ≤ kept i e a
  part : ∀ i d a, kept i d a ≤ left i d a

/-- The cut at which each request is granted, if any. -/
abbrev Grants := Nat → Option Nat

variable (w : Work)

/-- An amount that depends on the time since an earlier grant. -/
def since (f : Nat → Nat → Nat → Nat) (g : Grants) (t a j : Nat) : Nat :=
  match g j with
  | some s => if s < t then f j (t - s) a else 0
  | none => 0

abbrev opening := since w.left
abbrev lasting := since w.kept

def Undecided (g : Grants) (t j : Nat) : Prop := ∀ s, g j = some s → t ≤ s

/-- Waiting can work. The request fits once all temporary use is over. -/
def Able (n : Nat) (g : Grants) (t i : Nat) : Prop :=
  ∀ a, 0 < w.need i a → total n (lasting w g t a) + w.need i a ≤ w.limit a

/-- Granted at this cut, or waiting with a reservation. -/
def Acts (n : Nat) (g : Grants) (t j : Nat) : Prop :=
  g j = some t ∨ (Undecided g t j ∧ w.arrival j ≤ t ∧ Able w n g t j)

open Classical in
noncomputable def move (n : Nat) (g : Grants) (t a j : Nat) : Nat :=
  if Acts w n g t j then w.need j a else 0

/-- The test at one cut. It sees all use from earlier cuts and the moves
    ahead of it in line. -/
def Fits (n : Nat) (g : Grants) (t i : Nat) : Prop :=
  ∀ a, 0 < w.need i a →
    total n (opening w g t a) + total i (move w n g t a) + w.need i a ≤ w.limit a

/-- Every request goes at the first cut where it fits. -/
def Schedule (n : Nat) (g : Grants) : Prop :=
  ∀ i, i < n → ∀ t, g i = some t ↔
    (w.arrival i ≤ t ∧ Fits w n g t i ∧ ∀ s, w.arrival i ≤ s → s < t → ¬ Fits w n g s i)

variable {w}

theorem lasting_le (g : Grants) (t a j : Nat) : lasting w g t a j ≤ opening w g t a j := by
  unfold lasting opening since
  split
  · split
    · exact w.part _ _ _
    · exact Nat.le_refl _
  · exact Nat.le_refl _

theorem able_of_fits {n g t i} (h : Fits w n g t i) : Able w n g t i := by
  intro a pos
  have := h a pos
  have := total_le n fun j _ => lasting_le (w := w) g t a j
  omega

/-- What never comes back only grows, so a request that can work now could
    also have worked at every earlier cut. -/
theorem able_back {n g s t i} (le : s ≤ t) (h : Able w n g t i) : Able w n g s i := by
  intro a pos
  have now := h a pos
  have : total n (lasting w g s a) ≤ total n (lasting w g t a) := by
    apply total_le
    intro j _
    unfold lasting since
    split
    · rename_i u _
      by_cases hs : u < s
      · simp only [hs, show u < t by omega, if_true]
        exact w.grows _ _ _ _ (by omega)
      · simp [hs]
    · exact Nat.le_refl _
  omega

theorem able_of_grant {n g i t} (sched : Schedule w n g) (hi : i < n) (h : g i = some t) :
    Able w n g t i :=
  able_of_fits ((sched i hi t).1 h).2.1

theorem move_le (n : Nat) (g : Grants) (t a j : Nat) : move w n g t a j ≤ w.need j a := by
  unfold move; split <;> omega

theorem move_eq {n g t a j} (h : Acts w n g t j) : move w n g t a j = w.need j a := by
  unfold move; simp [h]

/-- Of finitely many granted requests, one went last. -/
theorem latest (g : Grants) (P : Nat → Prop) : ∀ n, (∃ j, j < n ∧ P j) → (∀ j, P j → ∃ s, g j = some s) →
    ∃ k s, k < n ∧ P k ∧ g k = some s ∧
      ∀ j u, j < n → P j → g j = some u → u < s ∨ (u = s ∧ j ≤ k) := by
  intro n
  induction n with
  | zero => intro ⟨j, hj, _⟩; omega
  | succ n ih =>
    intro ex granted
    by_cases earlier : ∃ j, j < n ∧ P j
    · obtain ⟨k, s, hk, pk, gk, best⟩ := ih earlier granted
      by_cases pn : P n
      · obtain ⟨u, gn⟩ := granted n pn
        by_cases newer : s ≤ u
        · refine ⟨n, u, by omega, pn, gn, ?_⟩
          intro j v hj pj gj
          by_cases e : j = n
          · subst e; rw [gn] at gj; cases gj; right; omega
          · have := best j v (by omega) pj gj; omega
        · refine ⟨k, s, by omega, pk, gk, ?_⟩
          intro j v hj pj gj
          by_cases e : j = n
          · subst e; rw [gn] at gj; cases gj; left; omega
          · exact best j v (by omega) pj gj
      · refine ⟨k, s, by omega, pk, gk, ?_⟩
        intro j v hj pj gj
        by_cases e : j = n
        · subst e; exact absurd pj pn
        · exact best j v (by omega) pj gj
    · obtain ⟨j, hj, pj⟩ := ex
      have e : j = n := by
        by_cases e : j = n
        · exact e
        · exact absurd ⟨j, by omega, pj⟩ earlier
      subst e
      obtain ⟨s, gj⟩ := granted j pj
      refine ⟨j, s, by omega, pj, gj, ?_⟩
      intro l v hl pl gl
      by_cases e : l = j
      · subst e; rw [gj] at gl; cases gl; right; omega
      · exact absurd ⟨l, by omega, pl⟩ earlier

/-- Look at the last request behind i that still uses the pool. When it was
    granted, i already had its reservation. The two fit together then, so i
    still fits beside everything granted behind it. -/
theorem beside {n g t i a} (sched : Schedule w n g) (hi : i < n) (open_ : Undecided g t i)
    (arrived : w.arrival i ≤ t)
    (before : ∀ s, s < t → w.arrival i ≤ s → Able w n g s i)
    (behind : ∃ j, i < j ∧ j < n ∧ 0 < opening w g t a j) :
    total n (opening w g t a) + total i (move w n g t a) + w.need i a ≤ w.limit a := by
  obtain ⟨k, s, hk, ⟨ik, usek⟩, gk, best⟩ :=
    latest g (fun j => i < j ∧ 0 < opening w g t a j) n
      (by obtain ⟨j, a, b, c⟩ := behind; exact ⟨j, b, a, c⟩)
      (by
        intro j ⟨_, pos⟩
        cases e : g j with
        | none => simp [opening, since, e] at pos
        | some s => exact ⟨s, rfl⟩)
  have st : s < t := by
    by_cases c : s < t
    · exact c
    · simp [opening, since, gk, c] at usek
  have needk : 0 < w.need k a := by
    simp only [opening, since, gk, st, if_true] at usek
    exact Nat.lt_of_lt_of_le usek (w.whole _ _ _)
  obtain ⟨ak, fitk, _⟩ := (sched k hk s).1 gk
  have test := fitk a needk
  have ai : w.arrival i ≤ s := Nat.le_trans (w.ordered i k (by omega)) ak
  -- Every row at t is covered by the row the last grant saw at s.
  have cover : ∀ j, j < n →
      opening w g t a j + upto i (w.need i a) (move w n g t a) j ≤
        opening w g s a j + upto k (w.need k a) (move w n g s a) j := by
    intro j hj
    have use_le : opening w g t a j ≤ w.need j a := by
      unfold opening since
      split
      · split
        · exact w.whole _ _ _
        · exact Nat.zero_le _
      · exact Nat.zero_le _
    -- A grant only gives units back as time passes.
    have older : ∀ u, g j = some u → u < s → opening w g t a j ≤ opening w g s a j := by
      intro u gu us
      simp only [opening, since, gu, us, show u < t by omega, if_true]
      exact w.shrinks _ _ _ _ (by omega)
    by_cases ji : j < i
    · -- Ahead of i. It counted in full at s unless it was granted before s.
      have jk : j < k := by omega
      simp only [upto, ji, jk, if_true]
      have aj : w.arrival j ≤ s := Nat.le_trans (w.ordered j i (by omega)) ai
      have full : Undecided g s j → Able w n g s j → move w n g s a j = w.need j a :=
        fun u v => move_eq (.inr ⟨u, aj, v⟩)
      cases gj : g j with
      | none =>
        have zero : opening w g t a j = 0 := by simp [opening, since, gj]
        by_cases act : Acts w n g t j
        · have able : Able w n g t j := by
            cases act with
            | inl e => rw [gj] at e; cases e
            | inr h => exact h.2.2
          have := full (by intro v e; rw [gj] at e; cases e) (able_back (by omega) able)
          have := move_le (w := w) n g t a j
          omega
        · have : move w n g t a j = 0 := by unfold move; simp [act]
          omega
      | some u =>
        by_cases ut : u < t
        · have quiet : move w n g t a j = 0 := by
            have : ¬ Acts w n g t j := by
              intro act
              cases act with
              | inl e => rw [gj] at e; cases e; omega
              | inr h => have := h.1 u gj; omega
            unfold move; simp [this]
          by_cases us : u < s
          · have := older u gj us; omega
          · have := full (by intro v e; rw [gj] at e; cases e; omega)
              (able_back (by omega) (able_of_grant sched hj gj))
            omega
        · have zero : opening w g t a j = 0 := by simp [opening, since, gj, ut]
          have := full (by intro v e; rw [gj] at e; cases e; omega)
            (able_back (by omega) (able_of_grant sched hj gj))
          have := move_le (w := w) n g t a j
          omega
    · by_cases e : j = i
      · subst e
        have zero : opening w g t a j = 0 := by
          unfold opening since
          split
          · rename_i u gu
            have := open_ u gu
            simp [show ¬ u < t by omega]
          · rfl
        have : move w n g s a j = w.need j a :=
          move_eq (.inr ⟨fun u gu => by have := open_ u gu; omega, ai, before s st ai⟩)
        simp only [upto, Nat.lt_irrefl, if_false, if_true, show j < k by omega]
        omega
      · have : upto i (w.need i a) (move w n g t a) j = 0 := by simp [upto, ji, e]
        rw [this]
        by_cases pos : 0 < opening w g t a j
        · cases gj : g j with
          | none => simp [opening, since, gj] at pos
          | some u =>
            cases best j u hj ⟨by omega, pos⟩ gj with
            | inl us => have := older u gj us; omega
            | inr same =>
              obtain ⟨us, jk⟩ := same
              subst us
              by_cases jk' : j = k
              · subst jk'; simp only [upto, Nat.lt_irrefl, if_false, if_true]; omega
              · have : move w n g u a j = w.need j a := move_eq (.inl gj)
                simp only [upto, show j < k by omega, if_true]
                omega
        · omega
  have sum := total_le n cover
  rw [total_add, total_add, total_upto i _ _ n hi, total_upto k _ _ n hk] at sum
  omega

/-- A request that fits is granted at that cut or before it. -/
theorem prompt {n g i} (sched : Schedule w n g) (hi : i < n) :
    ∀ t, w.arrival i ≤ t → Fits w n g t i → ∃ s, s ≤ t ∧ g i = some s := by
  intro t
  induction t using Nat.strongRecOn with
  | ind t ih =>
    intro arrived fits
    by_cases earlier : ∃ s, s < t ∧ w.arrival i ≤ s ∧ Fits w n g s i
    · obtain ⟨s, st, as, fs⟩ := earlier
      obtain ⟨r, rs, gr⟩ := ih s st as fs
      exact ⟨r, by omega, gr⟩
    · exact ⟨t, Nat.le_refl t, (sched i hi t).2 ⟨arrived, fits, fun s as st fs => earlier ⟨s, st, as, fs⟩⟩⟩

/-- Cut the line behind request m. Everyone still in it is granted at the same
    cut as before, or never in both cases. -/
theorem no_delay {n m : Nat} {g h : Grants} (mn : m ≤ n)
    (long : Schedule w n g) (short : Schedule w m h) : ∀ i, i < m → g i = h i := by
  have step : ∀ t, (∀ i, i < m → (g i = some t ↔ h i = some t)) ∧
      (∀ i, i < m → Undecided g t i → w.arrival i ≤ t → Able w m h t i → Able w n g t i) := by
    intro t
    induction t using Nat.strongRecOn with
    | ind t ih =>
      have past : ∀ i s, i < m → s < t → (g i = some s ↔ h i = some s) := fun i s hi st => (ih s st).1 i hi
      have same : ∀ f a i, i < m → since f g t a i = since f h t a i := by
        intro f a i hi
        unfold since
        cases gi : g i with
        | some s =>
          by_cases st : s < t
          · rw [(past i s hi st).1 gi]
          · cases hh : h i with
            | none => simp [st]
            | some u =>
              by_cases ut : u < t
              · have := (past i u hi ut).2 hh; rw [gi] at this; cases this; omega
              · simp [st, ut]
        | none =>
          cases hh : h i with
          | none => rfl
          | some u =>
            by_cases ut : u < t
            · have := (past i u hi ut).2 hh; rw [gi] at this; cases this
            · simp [ut]
      have und : ∀ i, i < m → (Undecided g t i ↔ Undecided h t i) := by
        intro i hi
        constructor
        · intro u s e
          by_cases st : s < t
          · exact u s ((past i s hi st).2 e)
          · omega
        · intro u s e
          by_cases st : s < t
          · exact u s ((past i s hi st).1 e)
          · omega
      have up : ∀ i, i < m → Undecided g t i → w.arrival i ≤ t → Able w m h t i → Able w n g t i := by
        intro i hi ui ai able a pos
        have now := able a pos
        rw [← total_congr m fun j hj => same w.kept a j hj] at now
        cases total_tail (lasting w g t a) m n mn with
        | inl e => rw [e]; exact now
        | inr found =>
          obtain ⟨j, mj, jn, use⟩ := found
          have := beside (a := a) long (by omega) ui ai
            (fun s st as => (ih s st).2 i hi (fun r e => by have := ui r e; omega) as (able_back (by omega) able))
            ⟨j, by omega, jn, Nat.lt_of_lt_of_le use (lasting_le g t a j)⟩
          have := total_le n fun j _ => lasting_le (w := w) g t a j
          omega
      have down : ∀ i, i < m → Able w n g t i → Able w m h t i := by
        intro i hi able a pos
        have now := able a pos
        have less := total_mono (lasting w g t a) m n mn
        have agree : total m (lasting w g t a) = total m (lasting w h t a) :=
          total_congr m fun j hj => same w.kept a j hj
        omega
      refine ⟨?_, up⟩
      intro i
      induction i using Nat.strongRecOn with
      | ind i line =>
        intro hi
        have moves : ∀ a, total i (move w n g t a) = total i (move w m h t a) := by
          intro a
          apply total_congr
          intro j ji
          have acts : Acts w n g t j ↔ Acts w m h t j := by
            constructor
            · intro act
              cases act with
              | inl e => exact .inl ((line j ji (by omega)).1 e)
              | inr r => exact .inr ⟨(und j (by omega)).1 r.1, r.2.1, down j (by omega) r.2.2⟩
            · intro act
              cases act with
              | inl e => exact .inl ((line j ji (by omega)).2 e)
              | inr r =>
                have u := (und j (by omega)).2 r.1
                exact .inr ⟨u, r.2.1, up j (by omega) u r.2.1 r.2.2⟩
          unfold move
          by_cases c : Acts w m h t j
          · rw [if_pos c, if_pos (acts.2 c)]
          · rw [if_neg c, if_neg fun x => c (acts.1 x)]
        have fits : Undecided g t i → w.arrival i ≤ t → (Fits w n g t i ↔ Fits w m h t i) := by
          intro ui ai
          constructor
          · intro f a pos
            have now := f a pos
            have less := total_mono (opening w g t a) m n mn
            have agree : total m (opening w g t a) = total m (opening w h t a) :=
              total_congr m fun j hj => same w.left a j hj
            have := moves a
            omega
          · intro f a pos
            have now := f a pos
            rw [← total_congr m fun j hj => same w.left a j hj, ← moves a] at now
            cases total_tail (opening w g t a) m n mn with
            | inl e => rw [e]; exact now
            | inr found =>
              obtain ⟨j, mj, jn, use⟩ := found
              exact beside long (by omega) ui ai
                (fun s st _ => able_back (by omega) (up i hi ui ai (able_of_fits f)))
                ⟨j, by omega, jn, use⟩
        constructor
        · intro e
          have ui : Undecided g t i := fun s gs => by rw [e] at gs; cases gs; omega
          obtain ⟨ai, fi, _⟩ := (long i (by omega) t).1 e
          obtain ⟨s, st, hs⟩ := prompt short hi t ai ((fits ui ai).1 fi)
          by_cases lt : s < t
          · have := (past i s hi lt).2 hs; rw [e] at this; cases this; omega
          · rw [hs]; congr 1; omega
        · intro e
          have ui : Undecided g t i := (und i hi).2 fun s hs => by rw [e] at hs; cases hs; omega
          obtain ⟨ai, fi, _⟩ := (short i hi t).1 e
          obtain ⟨s, st, gs⟩ := prompt long (by omega) t ai ((fits ui ai).2 fi)
          by_cases lt : s < t
          · have := (past i s hi lt).1 gs; rw [e] at this; cases this; omega
          · rw [gs]; congr 1; omega
  intro i hi
  cases gi : g i with
  | some t => exact ((step t).1 i hi |>.1 gi).symm
  | none =>
    cases hh : h i with
    | none => rfl
    | some t => have := ((step t).1 i hi).2 hh; rw [gi] at this; cases this

end MzAgents.Line
