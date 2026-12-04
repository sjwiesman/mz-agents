" Syntax highlighting for differential dataflow ddir programs (.ddp).
"
" The collection language is from differential-dataflow's interactive/src/parse/pipe.rs. Lambda
" bodies are corgi's postfix ML (corgi/src/frontend/ml.rs): `(a, b) eq`, `xs len`, `x call fsqrt`.

if exists('b:current_syntax')
  finish
endif

syn case match

" Statements and sources.
syn keyword ddpDeclare    let set var output nextgroup=ddpDefName skipwhite
syn keyword ddpDeclare    in
syn keyword ddpTypeDecl   type enum nextgroup=ddpTypeName skipwhite
syn keyword ddpSource     input import
syn keyword ddpModifier   limit strict
syn match   ddpDefName    contained '\h\w*'
syn match   ddpTypeName   contained '\h\w*'

" Collection operators, written after `|`.
syn match   ddpWordOp     '\<min\>'
syn match   ddpPipeOp     '\(|\s*\)\@<=\<\(map\|value\|join\|half_join\|min\|distinct\|count\|collect\|reduce\|filter\|flatmap\|negate\|arrange\|inspect\|lift_iter\|lift\|join_function\|delay\)\>'

" Corgi postfix words inside lambdas.
syn keyword ddpWordOp     add sub mul div rem neg eq ne lt le gt ge and or xor all any select max
syn keyword ddpWordOp     to_float parse_int hash
syn keyword ddpBuiltin    len head range zip append enlist cap_list cap_sum chunk clone cut find flatten
syn keyword ddpBuiltin    fold scan foldscan fold_add fold_all fold_any fold_max fold_min fold_mul
syn keyword ddpBuiltin    scan_add scan_all scan_any scan_max scan_min scan_mul gather get iota ref
syn keyword ddpBuiltin    sort sort_by sort_limit dedup group hash_group slices split transpose unit
syn keyword ddpBuiltin    unweave unwrap adjacent branch inject match map_variant
syn keyword ddpBuiltin    try_get try_gather try_zip try_chunk
syn keyword ddpCall       call nextgroup=ddpFunction skipwhite
syn match   ddpFunction   contained '\h\w*'
syn keyword ddpFunction   fabs fsqrt fexp fln ffloor fceil fround fsin fcos ftan fpow fpowi fint
syn keyword ddpFunction   fmin fmax feq fne flt fle fgt fge bit_length

" Shapes and constructors. Any other capitalized name is a declared type or variant.
syn match   ddpUserType   '\<\u\w*\>'
syn keyword ddpPrimType   int float
syn keyword ddpBuiltType  List Option Result
syn keyword ddpConstant   None Some Ok Err

" Scopes: `name: { ... }` and paths `a::b::x`.
syn match   ddpScopeLabel '\<\h\w*\ze\s*:\s*{'
syn match   ddpPathPart   '\<\l\w*\ze::'
syn match   ddpPathPart   '\<_\w*\ze::'
syn match   ddpPathSep    '::'

" Literals.
syn match   ddpField      '\.\d\+\>'
syn match   ddpNumber     '\<\d\+\>'
syn match   ddpFloat      '\<\d\+\.\d\+\([eE][+-]\=\d\+\)\=\>'
syn match   ddpFloat      '\<\d\+[eE][+-]\=\d\+\>'
syn region  ddpString     start='"' skip='\\.' end='"' contains=ddpEscape
syn match   ddpEscape     contained '\\.'
" @NAME@ markers that mz_workflows.ddir.engine replaces with integers before install.
syn match   ddpPlaceholder '@\u[A-Z0-9_]*@'

" Operators and punctuation. `--` comments are defined after `-` so they win.
syn match   ddpArrow      '->'
syn match   ddpPipe       '|'
syn match   ddpOperator   '[+*=]'
syn match   ddpOperator   '-\ze[^->]'
syn match   ddpWildcard   '\<_\>'
syn match   ddpTerminator ';'

syn keyword ddpTodo       contained TODO FIXME XXX NOTE
syn match   ddpComment    '--.*$' contains=ddpTodo,@Spell
" Corgi's own comment syntax, valid inside lambdas.
syn match   ddpComment    '#.*$'  contains=ddpTodo,@Spell

hi def link ddpDeclare     Keyword
hi def link ddpTypeDecl    Keyword
hi def link ddpSource      Keyword
hi def link ddpModifier    StorageClass
hi def link ddpDefName     Identifier
hi def link ddpTypeName    Type
hi def link ddpPipeOp      Function
hi def link ddpWordOp      Operator
hi def link ddpBuiltin     Special
hi def link ddpCall        Keyword
hi def link ddpFunction    Function
hi def link ddpUserType    Type
hi def link ddpPrimType    Type
hi def link ddpBuiltType   Type
hi def link ddpConstant    Constant
hi def link ddpScopeLabel  Label
hi def link ddpPathPart    Structure
hi def link ddpPathSep     Delimiter
hi def link ddpField       Identifier
hi def link ddpNumber      Number
hi def link ddpFloat       Float
hi def link ddpString      String
hi def link ddpEscape      SpecialChar
hi def link ddpPlaceholder Macro
hi def link ddpArrow       Operator
hi def link ddpPipe        Operator
hi def link ddpOperator    Operator
hi def link ddpWildcard    Special
hi def link ddpTerminator  Delimiter
hi def link ddpTodo        Todo
hi def link ddpComment     Comment

let b:current_syntax = 'ddp'
