//! A program assembled from an ordered list of files, planned as one text.
use std::fs;
use std::ops::Range;
use std::path::{Component, Path, PathBuf};

#[derive(Default)]
pub struct Program {
    pub text: String,
    /// Each file's name and range in the text.
    files: Vec<(String, Range<usize>)>,
}

impl Program {
    pub fn read(names: &[String]) -> Result<Self, String> {
        let mut texts = Vec::new();
        for name in names {
            let text = fs::read_to_string(name).map_err(|e| format!("{name}: {e}"))?;
            texts.push((name.clone(), text));
        }
        Ok(Self::join(texts))
    }

    /// End every file but the last with a newline, so a trailing comment
    /// cannot swallow the start of the next one.
    pub fn join(texts: impl IntoIterator<Item = (String, String)>) -> Self {
        let mut program = Self::default();
        for (name, text) in texts {
            if !program.text.is_empty() && !program.text.ends_with('\n') {
                program.text.push('\n');
            }
            let start = program.text.len();
            program.text.push_str(&text);
            program.files.push((name, start..program.text.len()));
        }
        program
    }

    pub fn split(&self) -> bool {
        self.files.len() > 1
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.files.iter().map(|(name, _)| name.as_str())
    }

    /// The file holding a span, and its offset in the text.
    pub fn locate(&self, span: &Range<usize>) -> Result<(&str, usize), String> {
        self.files
            .iter()
            .find(|(_, r)| r.start <= span.start && span.end <= r.end)
            .map(|(name, r)| (name.as_str(), r.start))
            .ok_or_else(|| "a statement crosses from one file into the next".into())
    }

    /// The number of lines before a file.
    pub fn lines_before(&self, file: usize) -> usize {
        let start = self.files[file].1.start;
        self.text[..start].bytes().filter(|&b| b == b'\n').count()
    }

    /// Apply ordered, disjoint replacements to the joined text.
    pub fn edit(&self, edits: &[(Range<usize>, String)]) -> String {
        replace(&self.text, 0, edits)
    }

    /// Write each file, with its share of the replacements, under its own path.
    pub fn write(&self, dir: &Path, edits: &[(Range<usize>, String)]) -> Result<(), String> {
        for ((name, range), path) in self.files.iter().zip(self.paths()?) {
            let inside: Vec<_> = edits
                .iter()
                .filter(|(r, _)| range.start <= r.start && r.end <= range.end)
                .cloned()
                .collect();
            let path = dir.join(path);
            fs::create_dir_all(path.parent().unwrap())
                .and_then(|()| {
                    let text = &self.text[range.clone()];
                    fs::write(&path, replace(text, range.start, &inside))
                })
                .map_err(|e| format!("{name}: {e}"))?;
        }
        Ok(())
    }

    /// Paths relative to the working directory, so that copies can keep them.
    pub fn paths(&self) -> Result<Vec<PathBuf>, String> {
        let cwd = std::env::current_dir().map_err(|e| e.to_string())?;
        let mut paths: Vec<PathBuf> = Vec::new();
        for name in self.names() {
            let path = Path::new(name);
            let path = path.strip_prefix(&cwd).unwrap_or(path);
            let path: PathBuf = path
                .components()
                .filter(|c| *c != Component::CurDir)
                .collect();
            if !path.components().all(|c| matches!(c, Component::Normal(_))) {
                return Err(format!(
                    "{name}: with several files, each must be under the working directory"
                ));
            }
            if paths.contains(&path) {
                return Err(format!("{name}: listed twice"));
            }
            paths.push(path);
        }
        Ok(paths)
    }
}

fn replace(text: &str, base: usize, edits: &[(Range<usize>, String)]) -> String {
    let mut out = text.to_owned();
    for (span, new) in edits.iter().rev() {
        out.replace_range(span.start - base..span.end - base, new);
    }
    out
}
