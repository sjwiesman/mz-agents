//! Enumerate single edits and preflight them using DDIR's installation planner.
mod program;
mod scope;
mod sites;

use interactive::parse::pipe::located;
use interactive::plan::{self, Report};
use program::Program;
use scope::Selector;
use serde::Serialize;
use sites::Site;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicUsize, Ordering};

const HELP: &str = "ddir-mutate list [--json] [--validate] [--jobs N] [selection] FILE.ddp...
ddir-mutate prepare --out NEW_DIRECTORY [--jobs N] [selection] FILE.ddp...
ddir-mutate emit --id ID FILE.ddp...
ddir-mutate join [--out NEW_DIRECTORY] FILE.ddp...
ddir-mutate instrument [--out NEW_DIRECTORY] FILE.ddp...

Several files are joined in the order given, as one program.

Selection: [--all | --binding PATH | --function PATH | --changed-since REV]
           [--scope binding|scc|neighbors] [--operators FAMILY,...]
Paths use ::, e.g. decide::rounds::holding. Quoted exports use output::NAME.
prepare writes ready mutants only and prints a JSON record for each candidate.
With several files it also writes ID/, a copy of the files with the edit applied.
join and instrument print the whole program, and with --out write its files.";

#[derive(Default)]
struct Options {
    selector: Selector,
    scope: String,
    families: BTreeSet<String>,
    files: Vec<String>,
    jobs: usize,
    out: Option<PathBuf>,
    id: Option<String>,
    json: bool,
    validate: bool,
}

fn options(command: &str, mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut opt = Options {
        scope: "binding".into(),
        jobs: 1,
        ..Default::default()
    };
    let mut selected = false;
    let selecting = matches!(command, "list" | "prepare");
    while let Some(arg) = args.next() {
        let mut value = || {
            args.next()
                .ok_or_else(|| format!("missing value for {arg}"))
        };
        match arg.as_str() {
            "--json" if command == "list" => opt.json = true,
            "--validate" if command == "list" => opt.validate = true,
            "--out" if matches!(command, "prepare" | "join" | "instrument") => {
                opt.out = Some(value()?.into())
            }
            "--jobs" if selecting => {
                opt.jobs = value()?
                    .parse()
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or("--jobs takes a positive number")?;
            }
            "--id" if command == "emit" => opt.id = Some(value()?),
            "--all" | "--binding" | "--function" | "--changed-since" if selecting => {
                if selected {
                    return Err("choose only one selection".into());
                }
                selected = true;
                opt.selector = match arg.as_str() {
                    "--binding" => Selector::Binding(value()?),
                    "--function" => Selector::Function(value()?),
                    "--changed-since" => Selector::Changed(value()?),
                    _ => Selector::All,
                };
            }
            "--operators" if selecting => {
                for name in value()?.split(',') {
                    if !sites::FAMILIES.contains(&name) {
                        return Err(format!(
                            "unknown operator family {name}, expected {}",
                            sites::FAMILIES.join(", ")
                        ));
                    }
                    opt.families.insert(name.to_string());
                }
            }
            "--scope" if selecting => {
                opt.scope = value()?;
                if !matches!(opt.scope.as_str(), "binding" | "scc" | "neighbors") {
                    return Err(format!("unknown scope {}", opt.scope));
                }
            }
            _ if !arg.starts_with('-') => opt.files.push(arg),
            _ => return Err(format!("unexpected argument {arg}\n{HELP}")),
        }
    }
    if opt.files.is_empty()
        || (command == "prepare" && opt.out.is_none())
        || (command == "emit" && opt.id.is_none())
    {
        return Err(HELP.into());
    }
    Ok(opt)
}

fn plan(text: &str) -> Result<Report, String> {
    let report = plan::report(text, &|_| None, &Default::default())?;
    if !report.unresolved.is_empty() {
        return Err(format!("unresolved sources: {:?}", report.unresolved));
    }
    let problems = &report.stages.last().unwrap().problems;
    if !problems.is_empty() {
        return Err(problems.join(", "));
    }
    Ok(report)
}

fn interface(base: &Report, other: &Report) -> Result<(), String> {
    let imports = |r: &Report| {
        r.stages[0]
            .program
            .root
            .imports
            .iter()
            .map(|i| (i.name.clone(), (i.from.clone(), i.shape.clone())))
            .collect::<BTreeMap<_, _>>()
    };
    if base.exports != other.exports || imports(base) != imports(other) {
        return Err("external input or output contract changed".into());
    }
    Ok(())
}

#[derive(Serialize)]
struct Record<'a> {
    #[serde(flatten)]
    site: &'a Site,
    status: &'static str,
    detail: Option<String>,
}

type Verdict = (&'static str, Option<String>);

/// Run `work` on each item, in order, using `jobs` threads. Every thread
/// plans its own baseline.
fn parallel<T: Send>(
    jobs: usize,
    source: &str,
    count: usize,
    work: impl Fn(&Report, usize) -> T + Sync,
) -> Vec<T> {
    let next = AtomicUsize::new(0);
    let run = || {
        let mut done = Vec::new();
        let mut base = None;
        loop {
            let i = next.fetch_add(1, Ordering::Relaxed);
            if i >= count {
                return done;
            }
            let base = base.get_or_insert_with(|| plan(source).expect("the baseline plans"));
            done.push((i, work(base, i)));
        }
    };
    let mut done: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..jobs.min(count))
            .map(|_| {
                // Planning recurses. The default for threads is below the main one's.
                std::thread::Builder::new()
                    .stack_size(64 << 20)
                    .spawn_scoped(scope, run)
                    .expect("spawn a planning thread")
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap_or_else(|e| std::panic::resume_unwind(e)))
            .collect()
    });
    done.sort_by_key(|(i, _)| *i);
    done.into_iter().map(|(_, t)| t).collect()
}

fn check(program: &Program, sites: &[Site], jobs: usize) -> Vec<Verdict> {
    let source = &program.text;
    let planned = parallel(jobs, source, sites.len(), |base, i| {
        let candidate = plan(&sites[i].apply(program))?;
        interface(base, &candidate)?;
        if base.compare_final(&candidate).is_empty() {
            return Ok(("unchanged", None));
        }
        let emitted = candidate.emit_ddp().ok();
        Ok(("ready", emitted.map(|e| sites::fingerprint(&e.text))))
    });
    // Emission is just an index. Confirm every match with compare_final.
    let mut by_plan: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    let mut verdicts: Vec<Verdict> = Vec::new();
    for (i, result) in planned.into_iter().enumerate() {
        verdicts.push(match result {
            Ok((status, key)) => {
                if let Some(key) = key {
                    by_plan.entry(key).or_default().push(i);
                }
                (status, None)
            }
            Err(e) => ("invalid", Some(e)),
        });
    }
    let groups: Vec<_> = by_plan.into_values().filter(|g| g.len() > 1).collect();
    let matched = parallel(jobs, source, groups.len(), |_, g| {
        let plan = |i: usize| plan(&sites[i].apply(program)).expect("planned before");
        let first = plan(groups[g][0]);
        let matches = |&&i: &&usize| first.compare_final(&plan(i)).is_empty();
        groups[g][1..]
            .iter()
            .filter(matches)
            .copied()
            .collect::<Vec<_>>()
    });
    for (group, same) in groups.iter().zip(matched) {
        for i in same {
            verdicts[i] = ("duplicate", Some(sites[group[0]].id.clone()));
        }
    }
    verdicts
}

/// Create a new directory, and in it the program's files with some edits.
fn write_files(
    program: &Program,
    out: &Path,
    edits: &[(Range<usize>, String)],
) -> Result<(), String> {
    fs::create_dir(out).map_err(|e| format!("{}: {e}", out.display()))?;
    program.write(out, edits)
}

fn run(command: &str, opt: Options) -> Result<(), String> {
    let program = Program::read(&opt.files)?;
    let source = &program.text;
    if program.split() {
        program.paths()?;
    }
    let base = plan(source).map_err(|e| format!("baseline: {e}"))?;
    let bindings = located::bindings(source);
    if matches!(command, "join" | "instrument") {
        let edits = if command == "join" {
            Vec::new()
        } else {
            sites::instrument(&bindings)
        };
        let text = program.edit(&edits);
        interface(&base, &plan(&text)?)?;
        if let Some(out) = &opt.out {
            write_files(&program, out, &edits)?;
        }
        print!("{text}");
        return Ok(());
    }
    let selected = scope::select(&program, &bindings, &opt.selector, &opt.scope)?;
    let mut sites = Vec::new();
    // The binding each site belongs to.
    let mut owners = Vec::new();
    for &i in &selected {
        for site in sites::enumerate(&program, &bindings[i])? {
            if opt.families.is_empty() || opt.families.contains(site.family) {
                sites.push(site);
                owners.push(i);
            }
        }
    }
    let mut ids = BTreeSet::new();
    if sites.iter().any(|s| !ids.insert(&s.id)) {
        return Err("mutation id collision".into());
    }
    if let Some(id) = opt.id {
        let site = sites
            .iter()
            .find(|s| s.id == id)
            .ok_or_else(|| format!("unknown mutation {id}"))?;
        print!("{}", site.apply(&program));
        return Ok(());
    }
    if let Some(out) = &opt.out {
        fs::create_dir(out).map_err(|e| format!("{}: {e}", out.display()))?
    }
    let verdicts = if opt.validate || opt.out.is_some() {
        // An invalid edit panics in the planner, which returns the message.
        let hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| ()));
        let verdicts = check(&program, &sites, opt.jobs);
        std::panic::set_hook(hook);
        verdicts
    } else {
        vec![("candidate", None); sites.len()]
    };
    let mut tested = BTreeSet::new();
    for ((site, owner), (status, detail)) in sites.iter().zip(owners).zip(verdicts) {
        if matches!(status, "ready" | "duplicate" | "candidate") {
            tested.insert(owner);
        }
        if let (Some(out), "ready") = (&opt.out, status) {
            let name = out.join(format!("{}.ddp", site.id));
            fs::write(name, site.apply(&program)).map_err(|e| e.to_string())?;
            if program.split() {
                write_files(&program, &out.join(&site.id), &site.edit)?;
            }
        }
        if opt.json || opt.out.is_some() {
            println!(
                "{}",
                serde_json::to_string(&Record {
                    site,
                    status,
                    detail
                })
                .unwrap()
            );
        } else {
            let file = if program.split() {
                format!("{}:", site.file)
            } else {
                String::new()
            };
            println!(
                "{} {file}{}:{} {} {} {:?} -> {:?} {} {}",
                site.id,
                site.line,
                site.column,
                site.binding,
                site.family,
                site.before,
                site.after,
                status,
                detail.unwrap_or_default()
            );
        }
    }
    if opt.families.is_empty() {
        // Inputs, aliases and calls have no operators of their own.
        let untested: Vec<_> = selected
            .iter()
            .filter(|i| !bindings[**i].operators.is_empty() && !tested.contains(*i))
            .map(|&i| bindings[i].path.join("::"))
            .collect();
        if !untested.is_empty() {
            eprintln!("No usable edits in: {}", untested.join(", "));
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();
    if matches!(command.as_str(), "--help" | "-h") {
        println!("{HELP}\nFamilies: {}", sites::FAMILIES.join(", "));
        return ExitCode::SUCCESS;
    }
    let result = if matches!(
        command.as_str(),
        "list" | "emit" | "join" | "instrument" | "prepare"
    ) {
        options(&command, args).and_then(|opt| run(&command, opt))
    } else {
        Err(HELP.into())
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("ddir-mutate: {e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn single(text: &str) -> Program {
        Program::join([("p.ddp".to_string(), text.to_string())])
    }

    fn all_sites(program: &Program) -> Vec<Site> {
        located::bindings(&program.text)
            .iter()
            .flat_map(|b| sites::enumerate(program, b).unwrap())
            .collect()
    }

    fn catalog(text: &str) -> Vec<Site> {
        all_sites(&single(text))
    }

    /// The edits in some families, as `before -> after`.
    fn edits(text: &str, families: &[&str]) -> Vec<String> {
        catalog(text)
            .iter()
            .filter(|s| families.contains(&s.family))
            .map(|s| format!("{} -> {}", s.before, s.after))
            .collect()
    }

    fn apply(site: &Site, text: &str) -> String {
        site.apply(&single(text))
    }

    /// Without the families added later, which have their own tests.
    fn original(text: &str) -> Vec<Site> {
        let mut sites = catalog(text);
        sites.retain(|s| {
            !matches!(s.family, "join" | "literal" | "projection")
                && !(s.family == "contribution" && !s.before.starts_with(['+', '-']))
        });
        sites
    }

    const EXAMPLE: &str = include_str!("../example/keep.ddp");

    #[test]
    fn stable_locations_and_single_edits() {
        let sites = original(EXAMPLE);
        let shifted = original(&format!("-- π\n{EXAMPLE}"));
        assert_eq!(sites.len(), 3);
        for (site, other) in sites.iter().zip(&shifted) {
            assert_eq!(site.id, other.id);
            assert_eq!(site.line + 1, other.line);
            assert_eq!(site.binding, "output::kept");
            assert_eq!(site.before, EXAMPLE[site.span.clone()]);
        }
        assert_eq!(apply(&sites[1], EXAMPLE), EXAMPLE.replace(" gt", " ge"));
        assert_eq!(sites[1].column, 45);
    }

    #[test]
    fn ignore_patterns_comments_strings_and_identifiers() {
        let text = r#"type A = int;
        let gt = input 0 : (A, int);
        output "gt" = gt | map((gt, x) -> (") gt", (x, gt) add -- (x,y) eq
              # (a,b) all
        )) | filter((_, y) -> ((y, 1) gt, (y, 2) lt) any);"#;
        let edits = original(text);
        assert_eq!(
            edits.iter().map(|s| s.after.as_str()).collect::<Vec<_>>(),
            ["sub", "", "ge", "le", "all"]
        );
        assert_eq!(apply(&edits[0], text), text.replace(") add", ") sub"));
    }

    #[test]
    fn strictness_with_and_without_projection() {
        let text = r#"let rows = input 0 : (int, int);
            output "a" = rows | lift | half_join(rows, 0);
            output "b" = rows | lift | half_join(rows, 1, (k, ((x, _), t)) -> (k, (x, t)));"#;
        let sites = original(text);
        assert_eq!(sites.len(), 2);
        assert_eq!(apply(&sites[0], text), text.replace("rows, 0", "rows, 1"));
        assert_eq!(apply(&sites[1], text), text.replace("rows, 1", "rows, 0"));
        for site in sites {
            plan(&apply(&site, text)).unwrap();
        }
    }

    #[test]
    fn fragments_and_nested_stages() {
        let text = r#"let x = input 0 : (int, int);
            let y = x(k, v) * !x(k, _) |- (k, (v, 1) sub);
            output "r" = x - (y | negate) | sum;"#;
        let sites = original(text);
        assert_eq!(
            sites.iter().map(|s| s.after.as_str()).collect::<Vec<_>>(),
            ["?", "add", "+", "", "", "count"]
        );
        assert_eq!(apply(&sites[3], text), text.replace("- (y | negate)", ""));
        assert_eq!(apply(&sites[4], text), text.replace("| negate", ""));
    }

    #[test]
    fn closed_function_inputs_do_not_capture_callers() {
        let text = r#"func f {
            input x : (int, int);
            output y = x | distinct;
        }
        let x = input 0 : (int, int);
        let a = call f { x = x };
        output "y" = a::y;"#;
        let b = located::bindings(text);
        let selected = |name: &str| {
            scope::select(
                &single(text),
                &b,
                &Selector::Binding(name.into()),
                "neighbors",
            )
            .unwrap()
        };
        assert_eq!(selected("f::y"), [0, 2].into());
        assert_eq!(selected("a"), [0, 1, 2, 3].into());
        assert_eq!(
            scope::select(
                &single(text),
                &b,
                &Selector::Function("f".into()),
                "binding"
            )
            .unwrap(),
            [0].into()
        );
        plan(&single(text).edit(&sites::instrument(&b))).unwrap();
    }

    #[test]
    fn function_and_loop_can_share_paths() {
        let text = r#"func r { input x : (int, int); output y = x | distinct; }
            let x = input 0 : (int, int);
            let r = loop { let y = x + last | distinct; set last = y; };
            let q = call r { x = x };
            output "a" = r::y;
            output "b" = q::y;"#;
        let b = located::bindings(text);
        let find = |name: &str, in_function| {
            b.iter()
                .position(|b| b.path.join("::") == name && b.in_function == in_function)
                .unwrap()
        };
        let select = |name: &str, scope| {
            scope::select(&single(text), &b, &Selector::Binding(name.into()), scope).unwrap()
        };
        let (inner, looped) = (find("r::y", true), find("r::y", false));
        assert_eq!(select("r::y", "binding"), [inner, looped].into());
        // References resolve to the loop from outside, and never into the function.
        assert_eq!(
            select("output::a", "neighbors"),
            [looped, find("output::a", false)].into()
        );
        let sites = original(text);
        let unique = |f: fn(&Site) -> &String| sites.iter().map(f).collect::<BTreeSet<_>>().len();
        assert_eq!(unique(|s| &s.id), sites.len());
        assert_eq!(unique(|s| &s.probe), 2);
        plan(&single(text).edit(&sites::instrument(&b))).unwrap();
    }

    #[test]
    fn feedback_component_excludes_its_inputs_and_consumers() {
        let text = r#"let x = input 0 : (int, int);
            let r = loop {
                let a = x + last | distinct;
                let b = a | distinct;
                set last = b;
                let tail = b | negate;
            };
            output "x" = r::tail;"#;
        let b = located::bindings(text);
        let selected = |scope| {
            scope::select(&single(text), &b, &Selector::Binding("r::a".into()), scope).unwrap()
        };
        assert_eq!(selected("binding"), [1].into());
        assert_eq!(selected("scc"), [1, 2, 3].into());
        assert_eq!(selected("neighbors"), [0, 1, 2, 3].into());
        assert!(scope::select(
            &single(text),
            &b,
            &Selector::Binding("missing".into()),
            "scc"
        )
        .is_err());
    }

    #[test]
    fn planner_classifies_changes_before_execution() {
        let text = r#"let x = input 0 : (int, int);
            let unused = x | distinct;
            output "kept" = x + x + x;"#;
        let program = single(text);
        let sites = original(text);
        let verdicts = check(&program, &sites, 1);
        assert_eq!(verdicts, check(&program, &sites, 4));
        assert_eq!(verdicts[0].0, "unchanged");
        assert_eq!(verdicts[2].0, "ready");
        assert_eq!(verdicts[4], ("duplicate", Some(sites[2].id.clone())));
        let base = plan(text).unwrap();
        assert!(interface(&base, &plan(&text.replace("kept", "other")).unwrap()).is_err());
        assert!(plan("let x = ;").is_err());
    }

    const ORDERED: &str = include_str!("../example/ordered.ddp");

    #[test]
    fn join_terms_and_relations() {
        assert_eq!(
            edits(ORDERED, &["join", "comparison"]),
            [
                "undo(k, p) * -> ",
                "* refusal(k, f) -> ",
                "* @lt(f, p) -> ",
                "lt -> le",
                "f, p -> p, f"
            ]
        );
        let program = single(ORDERED);
        let sites = all_sites(&program);
        let status = |before: &str| {
            let i = sites.iter().position(|s| s.before == before).unwrap();
            check(&program, &sites, 2)[i].0
        };
        assert_eq!(status("* @lt(f, p)"), "ready");
        assert_eq!(status("* refusal(k, f)"), "invalid");
        // A test cannot come first, so the atom before one stays.
        let text = r#"let a = input 0 : (int, (int, int));
            let b = input 1 : (int, int);
            output "x" = a(k, (v, -2)) * !b(k, _) * @sub(v, 7, d) * !@eq(d, v) |- (k, (v, d));"#;
        assert_eq!(
            edits(
                text,
                &["join", "comparison", "arithmetic", "membership", "literal"]
            ),
            [
                "-2 -> -1",
                "* !b(k, _) -> ",
                "! -> ?",
                "* @sub(v, 7, d) -> ",
                "sub -> add",
                "v, 7 -> 7, v",
                "7 -> 8",
                "* !@eq(d, v) -> ",
                "eq -> ne"
            ]
        );
        for site in catalog(text) {
            if site.before != "* @sub(v, 7, d)" {
                plan(&apply(&site, text)).unwrap();
            }
        }
    }

    #[test]
    fn first_operands_of_unions() {
        let text = r#"let x = input 0 : (int, int);
            let y = input 1 : (int, int);
            output "a" = x | distinct + y + x;
            output "b" = x - (y + x) | distinct;"#;
        let firsts: Vec<_> = catalog(text)
            .into_iter()
            .filter(|s| s.family == "contribution" && !s.before.starts_with(['+', '-']))
            .collect();
        let applied: Vec<_> = firsts.iter().map(|s| apply(s, text)).collect();
        assert_eq!(
            applied,
            [
                text.replace("x | distinct + y + x", " y + x"),
                text.replace("x - (y + x)", "(y + x) | negate"),
                text.replace("(y + x)", "( x)"),
            ]
        );
        for edited in applied {
            plan(&edited).unwrap();
        }
    }

    #[test]
    fn literals_limits_and_projections() {
        let text = r#"let x = input 0 : (int, (int, int));
            enum Kind = Low int | High int;
            output "a" = x | map((k, (a, b)) -> (k, ((a, 1) add, 2.5, (a, b).0, -1)));
            output "b" = x | reduce(limit 3, (k, vals) -> vals sort_limit 2);
            output "c" = x | reduce(limit 1, (k, vals) -> vals);
            output "d" = x | map((k, (a, b)) -> (k, (a, (b, 0) gt) branch 2 match (0 (p -> p), 1 (q -> q))));
            output "e" = x | join(x, (k, ((a, b), (c, d))) -> let s = (a, d) in (k, (b, (s, c))));
            output "f" = x | join(x, (k, (l, r)) -> (l, r));
            output "g" = x | join(x, (k, (l, r)) -> (k, l) );"#;
        assert_eq!(
            edits(text, &["literal", "reduction"]),
            ["1 -> 2", "-1 -> 0", "3 -> 4", "3 -> 2", "2 -> 3", "1 -> 2", "0 -> 1"]
        );
        assert_eq!(
            edits(text, &["projection"]),
            [
                "k, (b, (s, c)) -> (b, (s, c)), k",
                "b, (s, c) -> (s, c), b",
                "s, c -> c, s",
                "l, r -> r, l",
                "k, l -> l, k"
            ]
        );
    }

    #[test]
    fn several_files_keep_their_own_positions() {
        // No newline after a trailing comment.
        let one = "type A = int;\nlet x = input 0 : (A, int); -- in";
        let two = "let y = x\n  | distinct;\noutput \"y\" = y | negate;";
        let program = Program::join([("a.ddp".into(), one.into()), ("d/b.ddp".into(), two.into())]);
        let sites = all_sites(&program);
        assert_eq!(sites.len(), 2);
        for site in &sites {
            assert_eq!(site.file, "d/b.ddp");
            assert_eq!(two[site.span.clone()], site.before);
            plan(&site.apply(&program)).unwrap();
        }
        assert_eq!((sites[0].line, sites[0].column), (2, 3));
        // A position does not enter an id, so splitting a file preserves them.
        let ids = |s: &[Site]| s.iter().map(|s| s.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&sites), ids(&catalog(&program.text)));
        let broken = Program::join([
            ("a".into(), "let x = input 0 : (int, int); let y =".into()),
            ("b".into(), "x | distinct;".into()),
        ]);
        let binding = &located::bindings(&broken.text)[1];
        assert!(sites::enumerate(&broken, binding).is_err());
    }
}
