//! Optional byte ranges for tools editing DDP before lowering. The ordinary
//! parser discards locations. A stage spans its delimiter and arguments,
//! including any nested stages. Scalar bodies exclude the parameter pattern.

use super::{lex, Expr, Parser, Stmt, Token};
use std::ops::Range;

#[derive(Debug)]
pub struct Binding {
    /// Lexical path, including the enclosing function or loop.
    pub path: Vec<String>,
    /// Functions are closed. Even absolute paths inside one resolve at its root.
    pub in_function: bool,
    pub span: Range<usize>,
    /// Collection references as written, before scope resolution.
    pub reads: Vec<String>,
    pub call: Option<String>,
    pub operators: Vec<Operator>,
}

#[derive(Debug)]
pub enum Operator {
    Stage {
        span: Range<usize>,
        word: Range<usize>,
        strict: Option<Range<usize>>,
    },
    Membership(Range<usize>),
    Scalar(Range<usize>),
}

#[derive(Default)]
pub(super) struct Locations {
    pub(super) spans: Vec<Range<usize>>,
    stages: Vec<Range<usize>>,
    bindings: Vec<Binding>,
}

impl Locations {
    pub(super) fn stage(&mut self, tokens: Range<usize>) {
        self.stages.push(tokens);
    }

    fn range(&self, tokens: Range<usize>) -> Range<usize> {
        self.spans[tokens.start].start..self.spans[tokens.end - 1].end
    }

    pub(super) fn statement(
        &mut self,
        indices: Range<usize>,
        stmt: &Stmt,
        hoisted: &[Stmt],
        tokens: &[Token],
    ) {
        let span = self.range(indices.clone());
        let mut reads = Vec::new();
        // Fragment expansion may hoist a generated antijoin input.
        for item in hoisted {
            if let Stmt::Let(_, expr) = item {
                references(expr, &mut reads);
            }
        }
        let mut call = None;
        let name = match stmt {
            Stmt::Func { name, .. } | Stmt::Scope(name, ..) => {
                for binding in self
                    .bindings
                    .iter_mut()
                    .rev()
                    .take_while(|b| b.span.start > span.start)
                {
                    binding.path.insert(0, name.clone());
                    binding.in_function |= matches!(stmt, Stmt::Func { .. });
                }
                return;
            }
            Stmt::Var(..) => return,
            Stmt::Call { name, func, args } => {
                call = Some(func.clone());
                for (_, expr) in args {
                    references(expr, &mut reads);
                }
                name
            }
            Stmt::Let(name, expr)
            | Stmt::Set(name, expr)
            | Stmt::PublicLet(name, _, expr)
            | Stmt::Output(name, _, expr) => {
                references(expr, &mut reads);
                name
            }
        };
        let mut operators = Vec::new();
        for stage in std::mem::take(&mut self.stages) {
            let i = stage.start;
            let word = if tokens[i] == Token::Pipe { i + 1 } else { i };
            // The strictness bit is the last non-lambda argument.
            let strict = if matches!(&tokens[word], Token::Ident(s) if s == "half_join") {
                let bit = if matches!(tokens[stage.end - 2], Token::Lambda { .. }) {
                    stage.end - 4
                } else {
                    stage.end - 2
                };
                Some(self.spans[bit].clone())
            } else {
                None
            };
            operators.push(Operator::Stage {
                span: self.range(stage),
                word: self.spans[word].clone(),
                strict,
            });
        }
        for i in indices {
            match tokens[i] {
                Token::Bang | Token::Question if tokens[i + 1] != Token::At => {
                    operators.push(Operator::Membership(self.spans[i].clone()))
                }
                Token::Lambda { .. } | Token::Head(_) | Token::RelationArgs(_) => {
                    operators.push(Operator::Scalar(self.spans[i].clone()))
                }
                _ => (),
            }
        }
        self.bindings.push(Binding {
            path: vec![if matches!(stmt, Stmt::Output(..)) {
                format!("output::{name}")
            } else {
                name.clone()
            }],
            in_function: false,
            span,
            reads,
            call,
            operators,
        });
    }
}

fn references(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Name(name) => out.push(name.clone()),
        Expr::Path(path, root) => out.push(format!(
            "{}{}",
            if *root { "::" } else { "" },
            path.join("::")
        )),
        Expr::Input(_) => (),
        Expr::ResolvedPath { .. } => unreachable!("paths resolve after parsing"),
        Expr::Join(left, right, _) | Expr::HalfJoin(left, right, ..) => {
            references(left, out);
            references(right, out);
        }
        Expr::Concat(parts) => parts.iter().for_each(|p| references(p, out)),
        Expr::TypedSource(input, ..)
        | Expr::Map(input, _)
        | Expr::Filter(input, _)
        | Expr::FlatMap(input, _)
        | Expr::Reduce(input, _)
        | Expr::JoinFunction(input, _)
        | Expr::Inspect(input, _)
        | Expr::Negate(input)
        | Expr::Scale(input)
        | Expr::Lift(input)
        | Expr::Arrange(input) => references(input, out),
    }
}

/// Parse with the same grammar as `parse`, retaining source positions.
/// As with `parse`, malformed input can panic. Plan untrusted input first.
pub fn bindings(source: &str) -> Vec<Binding> {
    let mut locations = Box::<Locations>::default();
    let mut tokens = lex(source, 0, &mut |span| locations.spans.push(span));
    debug_assert_eq!(locations.spans.len(), tokens.len());
    tokens.push(Token::Eof);
    let mut parser = Parser::new(tokens);
    parser.locations = Some(locations);
    parser.collect_types();
    parser.parse_program();
    parser.locations.unwrap().bindings
}
