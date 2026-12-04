# DDP syntax for Vim and Neovim

Highlighting for ddir programs (`.ddp`), such as `src/mz_workflows/ddir/engine.ddp`. It covers the
collection language (`let`, `set`, `input`, `output`, scopes, `| map`, `| join`, ...) and the corgi
lambda bodies (`->`, `.N` projections, postfix words like `eq`, `cap_list`, `x call fsqrt`). It also
highlights the `@NAME@` placeholders that `mz_workflows.ddir.engine` replaces with integers.

## Install

Add this directory to the runtime path in `~/.vimrc` or `init.vim`:

```vim
set runtimepath+=~/mz-workflows/editors/vim
```

For Neovim with `init.lua`:

```lua
vim.opt.runtimepath:append(vim.fn.expand("~/mz-workflows/editors/vim"))
```

With a plugin manager, point it at the local directory instead, for example
`Plug '~/mz-workflows/editors/vim'` with vim-plug, or `{ dir = "~/mz-workflows/editors/vim" }` with lazy.nvim.

Opening a `.ddp` file then sets `filetype=ddp`. `gc` style commenting plugins use `-- `.

## Language server

`editors/ddp-lsp` is a language server built on ddir's own parser and shape inference, at the
revision `scripts/build_ddir.sh` pins. It gives:

- diagnostics from ddir as you type: parse and name errors, and shape conflicts, each on the
  statement or name it is about
- hover on a collection: its inferred `(key, val)` shape and the comment above its statement
- go to definition, references and highlights, for collections, scope paths (`cc::labels`) and
  lambda parameters
- a document outline, with scopes nested
- completion: after `|` the pipeline operators; where a collection goes, the visible bindings with
  their shapes and the scopes for paths; after `scope::` that scope's bindings; in a lambda body,
  its parameters, then corgi's words; after `call` the functions; in a shape, the shapes. With
  vim-lsp, trigger it with `<C-x><C-o>` once `omnifunc` is `lsp#complete`

`@NAME@` placeholders are checked as integers, as the engine installs them.

Build and install the `ddp-lsp` binary into `~/.cargo/bin`:

```sh
cargo install --path ~/mz-workflows/editors/ddp-lsp
```

With vim-lsp, register it for the `ddp` filetype:

```vim
if executable('ddp-lsp')
  augroup ddp_lsp
    autocmd!
    autocmd User lsp_setup call lsp#register_server({
      \ 'name': 'ddp-lsp',
      \ 'cmd': {server_info -> ['ddp-lsp']},
      \ 'allowlist': ['ddp'],
      \ })
  augroup END
endif
```

With Neovim 0.11 or later:

```lua
vim.lsp.config("ddp", { cmd = { "ddp-lsp" }, filetypes = { "ddp" }, root_markers = { ".git" } })
vim.lsp.enable("ddp")
```

For VS Code, `editors/vscode` packages the same highlighting and this server as an extension; see
its README.

When a program does not parse, hover keeps showing the shapes from the last version that did,
and says so.

## Source of the word lists

The keywords and collection operators come from differential-dataflow's
`interactive/src/parse/pipe.rs`. The lambda words come from corgi's `frontend/ml.rs` and the ddir
base scope (the `f*` float functions and `bit_length`). Update `syntax/ddp.vim` when either grows a
word.
