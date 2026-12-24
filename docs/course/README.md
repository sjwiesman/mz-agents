# Learn materialized workflows and agents

An interactive course for people who know Materialize. The reader edits a Python program and a log of row changes. The page shows the answers at each time, what ran, what was reused and what was sent. In some agent lessons the reader plays the model.

The SDK, the worker relay and the engine program are the ones in this repository, compiled for the browser. The page has no Materialize. A log of row changes stands in for the views.

| Path | Contents |
| --- | --- |
| [`page/lessons.js`](page/lessons.js) | The lessons, with a solution and a second log to check each task |
| [`page/page.js`](page/page.js) | Editors, timeline, results and the checker |
| [`page/worker.js`](page/worker.js) | Starts Python and the engine off the page's thread |
| [`host/host.py`](host/host.py) | Closes one cut at a time and does what Materialize does with rows |
| [`engine/`](engine/) | The vendored DDIR server as one synchronous WebAssembly session |

## Build

Building needs Rust, Python and uv. Serve the folder with any static file server.

```sh
docs/course/fetch.sh /tmp/course
uv run python docs/course/build.py /tmp/course/site \
    --engine /tmp/course/engine.wasm --pyodide /tmp/course/package --wheels /tmp/course/wheels
python3 -m http.server --directory /tmp/course/site
```

## Check against the native runtime

A lesson file is JSON with `program` and `log`. Both commands report the public views at each time, and the two must agree. The native run needs a local Materialize and the native DDIR server, and takes about a second for each cut.

```sh
node docs/course/check/page.mjs /tmp/course/site lesson.json   # writes lesson.page.json
uv run python docs/course/check/native.py lesson.json
```
