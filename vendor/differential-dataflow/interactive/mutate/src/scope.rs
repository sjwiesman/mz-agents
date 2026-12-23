//! Select bindings before doing any per-mutant planning.
use crate::program::Program;
use interactive::parse::pipe::located::{self, Binding};
use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;

type Set = BTreeSet<usize>;

#[derive(Default)]
pub enum Selector {
    #[default]
    All,
    Binding(String),
    Function(String),
    Changed(String),
}

/// A function and a loop can share a name, so a path alone is ambiguous.
fn key(b: &Binding) -> (bool, String) {
    (b.in_function, b.path.join("::"))
}

pub fn select(
    program: &Program,
    bindings: &[Binding],
    selector: &Selector,
    scope: &str,
) -> Result<Set, String> {
    let names: BTreeMap<_, _> = bindings
        .iter()
        .enumerate()
        .map(|(i, b)| (key(b), i))
        .collect();
    if names.len() != bindings.len() {
        return Err("ambiguous binding names in source".into());
    }
    let seeds = match selector {
        Selector::All => (0..bindings.len()).collect(),
        Selector::Binding(name) => {
            let hits: Set = names
                .iter()
                .filter(|((_, k), _)| k == name)
                .map(|(_, i)| *i)
                .collect();
            if hits.is_empty() {
                return Err(format!("unknown binding {name}"));
            }
            hits
        }
        Selector::Function(name) => {
            let prefix = format!("{name}::");
            let hits: Set = names
                .iter()
                .filter(|((_, k), _)| k.starts_with(&prefix))
                .map(|(_, i)| *i)
                .collect();
            if hits.is_empty() {
                return Err(format!("unknown or empty function/scope {name}"));
            }
            hits
        }
        Selector::Changed(rev) => changed(program, bindings, rev)?,
    };
    if scope == "binding" || seeds.len() == bindings.len() {
        return Ok(seeds);
    }
    let mut inputs = vec![Set::new(); bindings.len()];
    let mut users = inputs.clone();
    for (i, b) in bindings.iter().enumerate() {
        let mut link = |j| {
            inputs[i].insert(j);
            users[j].insert(i);
        };
        for read in &b.reads {
            let root = usize::from(b.in_function);
            let depth = if read.starts_with("::") {
                root
            } else {
                b.path.len() - 1
            };
            let read = read.trim_start_matches("::");
            for n in (root..=depth).rev() {
                let path = b.path[..n]
                    .iter()
                    .map(String::as_str)
                    .chain([read])
                    .collect::<Vec<_>>()
                    .join("::");
                // A qualified reference can name an output of a call.
                let call = path
                    .rsplit_once("::")
                    .and_then(|(p, _)| names.get(&(b.in_function, p.to_string())))
                    .filter(|&&j| bindings[j].call.is_some());
                if let Some(&j) = names.get(&(b.in_function, path)).or(call) {
                    link(j);
                    break;
                }
            }
        }
        // A call can depend on any binding in its definition.
        if let Some(func) = &b.call {
            for (j, inner) in bindings.iter().enumerate() {
                if inner.in_function && &inner.path[0] == func {
                    link(j)
                }
            }
        }
    }
    let mut selected = seeds.clone();
    for i in seeds {
        if scope == "neighbors" {
            selected.extend(inputs[i].union(&users[i]).copied());
        } else {
            let upstream = reachable(i, &inputs);
            selected.extend(reachable(i, &users).intersection(&upstream).copied());
        }
    }
    Ok(selected)
}

fn reachable(start: usize, edges: &[Set]) -> Set {
    let mut seen = Set::new();
    let mut todo = vec![start];
    while let Some(i) = todo.pop() {
        if seen.insert(i) {
            todo.extend(&edges[i]);
        }
    }
    seen
}

fn git(args: &[&str]) -> Result<String, String> {
    let result = Command::new("git")
        .arg("--literal-pathspecs")
        .args(args)
        .output()
        .map_err(|e| e.to_string())?;
    if !result.status.success() {
        return Err(String::from_utf8_lossy(&result.stderr).to_string());
    }
    String::from_utf8(result.stdout).map_err(|e| e.to_string())
}

fn changed(program: &Program, bindings: &[Binding], rev: &str) -> Result<Set, String> {
    let commit = git(&[
        "rev-parse",
        "--verify",
        "--end-of-options",
        &format!("{rev}^{{commit}}"),
    ])?;
    let commit = commit.trim();
    let mut old = Vec::new();
    let mut diffs = Vec::new();
    for file in program.names() {
        let tracked = git(&["ls-files", "-z", "--full-name", "--", file])?;
        let path = tracked.split('\0').next().unwrap_or_default();
        if path.is_empty() {
            return Ok((0..bindings.len()).collect());
        }
        let diff = git(&[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--unified=0",
            commit,
            "--",
            file,
        ])?;
        // Content lines have a prefix, so this only matches the diff's own header.
        let text = if diff.contains("\nnew file mode ") {
            String::new()
        } else {
            git(&["show", "--no-textconv", &format!("{commit}:{path}")])?
        };
        old.push((file.to_string(), text));
        diffs.push(diff);
    }
    // Names and types can come from other files, so compare whole programs.
    let old = Program::join(old);
    let mut all = Vec::new();
    for (i, diff) in diffs.iter().enumerate() {
        for mut hunk in hunks(diff)? {
            hunk.old.0 += old.lines_before(i);
            hunk.new.0 += program.lines_before(i);
            all.push(hunk);
        }
    }
    Ok(affected(&program.text, bindings, &old.text, &all))
}

/// The first line (from one) and line count on each side of a change.
struct Hunk {
    old: (usize, usize),
    new: (usize, usize),
}

fn hunks(diff: &str) -> Result<Vec<Hunk>, String> {
    let parse = |line: &str| {
        let range = |field, sign| {
            let text = line.split_whitespace().nth(field)?.strip_prefix(sign)?;
            let (first, count) = text.split_once(',').unwrap_or((text, "1"));
            Some((first.parse().ok()?, count.parse().ok()?))
        };
        Some(Hunk {
            old: range(1, '-')?,
            new: range(2, '+')?,
        })
    };
    diff.lines()
        .filter(|l| l.starts_with("@@ "))
        .map(|l| parse(l).ok_or_else(|| format!("unexpected git hunk: {l}")))
        .collect()
}

/// Bindings overlapping `count` lines from one-based line `first`, and whether
/// any of those lines holds code outside every binding.
fn touched(source: &str, bindings: &[Binding], first: usize, count: usize) -> (Set, bool) {
    let mut hits = Set::new();
    let mut outside = false;
    let mut begin = 0;
    for (n, line) in source.split_inclusive('\n').enumerate() {
        let end = begin + line.len();
        if n + 1 >= first && n + 1 < first + count {
            let mut matched = false;
            for (i, b) in bindings.iter().enumerate() {
                if b.span.start < end && b.span.end > begin {
                    hits.insert(i);
                    matched = true;
                }
            }
            let text = line.trim();
            outside |= !matched && !text.is_empty() && !text.starts_with("--");
        }
        begin = end;
    }
    (hits, outside)
}

fn affected(source: &str, bindings: &[Binding], old: &str, hunks: &[Hunk]) -> Set {
    let all = || (0..bindings.len()).collect();
    if hunks.is_empty() {
        return Set::new();
    }
    // The old revision need not parse with today's grammar.
    let Ok(old_bindings) = std::panic::catch_unwind(|| located::bindings(old)) else {
        return all();
    };
    let names: BTreeMap<_, _> = bindings
        .iter()
        .enumerate()
        .map(|(i, b)| (key(b), i))
        .collect();
    let mut selected = Set::new();
    for hunk in hunks {
        let (hits, outside) = touched(source, bindings, hunk.new.0, hunk.new.1);
        let (old_hits, old_outside) = touched(old, &old_bindings, hunk.old.0, hunk.old.1);
        // A deletion or a change outside a binding (e.g. type declarations)
        // can affect arbitrary uses. Widen rather than silently miss them.
        if hunk.new.1 == 0 || outside || old_outside {
            return all();
        }
        selected.extend(hits);
        for i in old_hits {
            match names.get(&key(&old_bindings[i])) {
                Some(&j) => selected.insert(j),
                // The binding was removed, renamed or commented out.
                None => return all(),
            };
        }
    }
    selected
}

#[cfg(test)]
mod tests {
    use super::*;
    use interactive::parse::pipe::located::bindings;

    #[test]
    fn diff_uses_new_line_ranges_and_widens_for_declarations_and_deletions() {
        let text =
            "type A = int;\nlet x = input 0 : (A, int);\nlet y = x\n | distinct;\noutput z = y;\n";
        let b = bindings(text);
        let pick = |s| affected(text, &b, text, &hunks(s).unwrap());
        assert_eq!(pick("@@ -4 +4 @@"), [1].into());
        assert_eq!(pick("@@ -3 +3,2 @@\n@@ -5 +5 @@"), [1, 2].into());
        assert_eq!(pick("@@ -1 +1 @@"), [0, 1, 2].into());
        assert_eq!(pick("@@ -2 +1,0 @@"), [0, 1, 2].into());
        assert!(pick("").is_empty());
    }

    #[test]
    fn diff_checks_what_the_old_side_removed() {
        let old = "type A = int;\nlet x = input 0 : (int, int);\nlet y = x\n | distinct;\noutput z = y;\n-- note\n";
        let pick = |new: &str, diff| affected(new, &bindings(new), old, &hunks(diff).unwrap());
        // Commented out, including when an equal number of lines remains.
        let commented = old.replace("output z", "-- output z");
        assert_eq!(pick(&commented, "@@ -5 +5 @@"), [0, 1].into());
        // A declaration removed next to an edited binding.
        let untyped = old.replace("type A = int;\nlet x = input 0", "let x = input 1");
        assert_eq!(pick(&untyped, "@@ -1,2 +1 @@"), [0, 1, 2].into());
        // A binding removed next to an edited binding.
        let unbound = old.replace("let y = x\n | distinct;\noutput z = y;", "output z = x;");
        assert_eq!(pick(&unbound, "@@ -3,3 +3 @@"), [0, 1].into());
        // Shrinking a binding or editing a comment stays narrow.
        let shorter = old.replace("x\n | distinct;", "x;");
        assert_eq!(pick(&shorter, "@@ -3,2 +3 @@"), [1].into());
        let noted = old.replace("-- note", "-- other");
        assert!(pick(&noted, "@@ -6 +6 @@").is_empty());
        // An unparseable old revision widens. A new file has no old side.
        assert_eq!(
            affected(
                old,
                &bindings(old),
                "let = ;\n",
                &hunks("@@ -1 +2 @@").unwrap()
            )
            .len(),
            3
        );
        assert_eq!(
            affected(old, &bindings(old), "", &hunks("@@ -0,0 +1,6 @@").unwrap()).len(),
            3
        );
    }
}
