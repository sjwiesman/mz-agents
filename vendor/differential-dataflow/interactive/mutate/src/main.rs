//! Enumerate single edits and preflight them using DDIR's installation planner.
mod scope;
mod sites;

use interactive::parse::pipe::located;
use interactive::plan::{self, Report};
use scope::Selector;
use serde::Serialize;
use sites::Site;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

const HELP: &str = "ddir-mutate list [--json] [--validate] [selection] PROGRAM.ddp
ddir-mutate prepare --out NEW_DIRECTORY [selection] PROGRAM.ddp
ddir-mutate emit --id ID PROGRAM.ddp
ddir-mutate instrument PROGRAM.ddp

Selection: [--all | --binding PATH | --function PATH | --changed-since REV]
           [--scope binding|scc|neighbors] [--operators FAMILY,...]
Paths use ::, e.g. decide::rounds::holding. Quoted exports use output::NAME.
prepare writes ready mutants only and prints a JSON record for each candidate.";

#[derive(Default)]
struct Options {
    selector: Selector,
    scope: String,
    families: BTreeSet<String>,
    file: String,
    out: Option<PathBuf>,
    id: Option<String>,
    json: bool,
    validate: bool,
}

fn options(command: &str, mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut opt = Options {
        scope: "binding".into(),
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
            "--out" if command == "prepare" => opt.out = Some(value()?.into()),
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
            _ if !arg.starts_with('-') && opt.file.is_empty() => opt.file = arg,
            _ => return Err(format!("unexpected argument {arg}\n{HELP}")),
        }
    }
    if opt.file.is_empty()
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

#[derive(Default)]
struct Checked {
    // Emission is just an index. Confirm every match with compare_final.
    by_plan: BTreeMap<String, usize>,
}

impl Checked {
    fn check(
        &mut self,
        base: &Report,
        source: &str,
        sites: &[Site],
        i: usize,
    ) -> Result<(&'static str, Option<String>), String> {
        let candidate = plan(&sites[i].apply(source))?;
        interface(base, &candidate)?;
        if base.compare_final(&candidate).is_empty() {
            return Ok(("unchanged", None));
        }
        if let Ok(emitted) = candidate.emit_ddp() {
            let key = sites::fingerprint(&emitted.text);
            if let Some(&j) = self.by_plan.get(&key) {
                let prior = plan(&sites[j].apply(source))?;
                if prior.compare_final(&candidate).is_empty() {
                    return Ok(("duplicate", Some(sites[j].id.clone())));
                }
            } else {
                self.by_plan.insert(key, i);
            }
        }
        Ok(("ready", None))
    }
}

fn run(command: &str, opt: Options) -> Result<(), String> {
    let source = fs::read_to_string(&opt.file).map_err(|e| format!("{}: {e}", opt.file))?;
    let base = plan(&source).map_err(|e| format!("baseline: {e}"))?;
    let bindings = located::bindings(&source);
    if command == "instrument" {
        let text = sites::instrument(&source, &bindings);
        interface(&base, &plan(&text)?)?;
        print!("{text}");
        return Ok(());
    }
    let selected = scope::select(&source, &opt.file, &bindings, &opt.selector, &opt.scope)?;
    let sites: Vec<_> = selected
        .into_iter()
        .flat_map(|i| sites::enumerate(&source, &bindings[i]))
        .filter(|s| opt.families.is_empty() || opt.families.contains(s.family))
        .collect();
    let mut ids = BTreeSet::new();
    if sites.iter().any(|s| !ids.insert(&s.id)) {
        return Err("mutation id collision".into());
    }
    if let Some(id) = opt.id {
        let site = sites
            .iter()
            .find(|s| s.id == id)
            .ok_or_else(|| format!("unknown mutation {id}"))?;
        print!("{}", site.apply(&source));
        return Ok(());
    }
    if let Some(out) = &opt.out {
        fs::create_dir(out).map_err(|e| format!("{}: {e}", out.display()))?
    }
    let mut checked = Checked::default();
    for (i, site) in sites.iter().enumerate() {
        let (status, detail) = if opt.validate || opt.out.is_some() {
            checked
                .check(&base, &source, &sites, i)
                .unwrap_or_else(|e| ("invalid", Some(e)))
        } else {
            ("candidate", None)
        };
        if let Some(out) = &opt.out {
            if status == "ready" {
                fs::write(out.join(format!("{}.ddp", site.id)), site.apply(&source))
                    .map_err(|e| e.to_string())?;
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
            println!(
                "{} {}:{} {} {} {:?} -> {:?} {} {}",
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
    Ok(())
}

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();
    if matches!(command.as_str(), "--help" | "-h") {
        println!("{HELP}\nFamilies: {}", sites::FAMILIES.join(", "));
        return ExitCode::SUCCESS;
    }
    let result = if matches!(command.as_str(), "list" | "emit" | "instrument" | "prepare") {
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

    fn catalog(text: &str) -> Vec<Site> {
        located::bindings(text)
            .iter()
            .flat_map(|b| sites::enumerate(text, b))
            .collect()
    }

    const EXAMPLE: &str = include_str!("../example/keep.ddp");

    #[test]
    fn stable_locations_and_single_edits() {
        let sites = catalog(EXAMPLE);
        let shifted = catalog(&format!("-- π\n{EXAMPLE}"));
        assert_eq!(sites.len(), 3);
        for (site, other) in sites.iter().zip(&shifted) {
            assert_eq!(site.id, other.id);
            assert_eq!(site.line + 1, other.line);
            assert_eq!(site.binding, "output::kept");
            assert_eq!(site.before, EXAMPLE[site.span.clone()]);
        }
        assert_eq!(sites[1].apply(EXAMPLE), EXAMPLE.replace(" gt", " ge"));
        assert_eq!(sites[1].column, 45);
    }

    #[test]
    fn ignore_patterns_comments_strings_and_identifiers() {
        let text = r#"type A = int;
        let gt = input 0 : (A, int);
        output "gt" = gt | map((gt, x) -> (") gt", (x, gt) add -- (x,y) eq
              # (a,b) all
        )) | filter((_, y) -> ((y, 1) gt, (y, 2) lt) any);"#;
        let edits = catalog(text);
        assert_eq!(
            edits.iter().map(|s| s.after).collect::<Vec<_>>(),
            ["sub", "", "ge", "le", "all"]
        );
        assert_eq!(edits[0].apply(text), text.replace(") add", ") sub"));
    }

    #[test]
    fn strictness_with_and_without_projection() {
        let text = r#"let rows = input 0 : (int, int);
            output "a" = rows | lift | half_join(rows, 0);
            output "b" = rows | lift | half_join(rows, 1, (k, ((x, _), t)) -> (k, (x, t)));"#;
        let sites = catalog(text);
        assert_eq!(sites.len(), 2);
        assert_eq!(sites[0].apply(text), text.replace("rows, 0", "rows, 1"));
        assert_eq!(sites[1].apply(text), text.replace("rows, 1", "rows, 0"));
        for site in sites {
            plan(&site.apply(text)).unwrap();
        }
    }

    #[test]
    fn fragments_and_nested_stages() {
        let text = r#"let x = input 0 : (int, int);
            let y = x(k, v) * !x(k, _) |- (k, (v, 1) sub);
            output "r" = x - (y | negate) | sum;"#;
        let sites = catalog(text);
        assert_eq!(
            sites.iter().map(|s| s.after).collect::<Vec<_>>(),
            ["?", "add", "+", "", "", "count"]
        );
        assert_eq!(sites[3].apply(text), text.replace("- (y | negate)", ""));
        assert_eq!(sites[4].apply(text), text.replace("| negate", ""));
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
            scope::select(text, "", &b, &Selector::Binding(name.into()), "neighbors").unwrap()
        };
        assert_eq!(selected("f::y"), [0, 2].into());
        assert_eq!(selected("a"), [0, 1, 2, 3].into());
        assert_eq!(
            scope::select(text, "", &b, &Selector::Function("f".into()), "binding").unwrap(),
            [0].into()
        );
        plan(&sites::instrument(text, &b)).unwrap();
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
            scope::select(text, "", &b, &Selector::Binding(name.into()), scope).unwrap()
        };
        let (inner, looped) = (find("r::y", true), find("r::y", false));
        assert_eq!(select("r::y", "binding"), [inner, looped].into());
        // References resolve to the loop from outside, and never into the function.
        assert_eq!(
            select("output::a", "neighbors"),
            [looped, find("output::a", false)].into()
        );
        let sites = catalog(text);
        let unique = |f: fn(&Site) -> &String| sites.iter().map(f).collect::<BTreeSet<_>>().len();
        assert_eq!(unique(|s| &s.id), sites.len());
        assert_eq!(unique(|s| &s.probe), 2);
        plan(&sites::instrument(text, &b)).unwrap();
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
        let selected =
            |scope| scope::select(text, "", &b, &Selector::Binding("r::a".into()), scope).unwrap();
        assert_eq!(selected("binding"), [1].into());
        assert_eq!(selected("scc"), [1, 2, 3].into());
        assert_eq!(selected("neighbors"), [0, 1, 2, 3].into());
        assert!(scope::select(text, "", &b, &Selector::Binding("missing".into()), "scc").is_err());
    }

    #[test]
    fn planner_classifies_changes_before_execution() {
        let text = r#"let x = input 0 : (int, int);
            let unused = x | distinct;
            output "kept" = x + x + x;"#;
        let base = plan(text).unwrap();
        let sites = catalog(text);
        let mut checked = Checked::default();
        assert_eq!(
            checked.check(&base, text, &sites, 0).unwrap().0,
            "unchanged"
        );
        assert_eq!(checked.check(&base, text, &sites, 2).unwrap().0, "ready");
        assert_eq!(
            checked.check(&base, text, &sites, 4).unwrap(),
            ("duplicate", Some(sites[2].id.clone()))
        );
        assert!(interface(&base, &plan(&text.replace("kept", "other")).unwrap()).is_err());
        assert!(plan("let x = ;").is_err());
    }
}
