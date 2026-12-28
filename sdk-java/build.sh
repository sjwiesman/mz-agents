#!/usr/bin/env bash
# Compile the API and both examples, unless that is done already, and print two directories: the classes
# and the libraries. Each is named after a digest of its inputs, so several builds can run at once.
#   JAVA_HOME      the JDK to use. Otherwise the one on the PATH
#   JAVA_RELEASE   the release to compile for. Otherwise that of the JDK
#   PROTOC         optional local compiler matching the Java runtime dependency
set -euo pipefail
cd "$(dirname "$0")"

javac="${JAVA_HOME:+$JAVA_HOME/bin/}javac"
release=(${JAVA_RELEASE:+--release "$JAVA_RELEASE"})
flags=("-Xlint:all,-requires-automatic" -Werror ${release[@]+"${release[@]}"})

# What an application declares and what its policies return, relative to ../proto as in the imports.
# Only the in-memory test peer reads runtime frames. The worker passes them through to the core.
contracts=(mz_workflows_contracts/{application,schema,rules,protocol/runtime}.proto)

# What this host exchanges with the core, relative to ../sdk-core/proto.
host=(host.proto expansion.proto)

digest() { shasum -a 256 | cut -c1-16; }

# Run a command that fills a new directory, which gets its name only once it is complete.
once() {
    local out="$1" part
    shift
    if [[ -d "$out" ]]; then return; fi
    part="$(mktemp -d build/part.XXXXXX)"
    "$@" "$part" >&2
    # A concurrent build can have finished first, with the same content.
    if [[ -d "$out" ]]; then rm -rf "$part"; else mv "$part" "$out"; fi
}

fetch() { mvn -q -B org.apache.maven.plugins:maven-dependency-plugin:3.7.0:copy-dependencies -DincludeScope=runtime -DoutputDirectory="$PWD/$1"; }

fetch_protoc() {
    mvn -q -B org.apache.maven.plugins:maven-dependency-plugin:3.7.0:copy \
        -Dartifact="com.google.protobuf:protoc:$protobuf:exe:$platform" -DoutputDirectory="$PWD/$1"
    mv "$1/protoc-$protobuf-$platform.exe" "$1/protoc"
    chmod +x "$1/protoc"
}

compile() {
    local out="$1"
    mkdir -p "$out/generated"
    "$compiler" -I ../sdk-core/proto -I ../proto --java_out="$out/generated" \
        "${host[@]}" "${contracts[@]}"
    # The lint flags are for our own code, so the generated classes are compiled first.
    "$javac" -nowarn -proc:none ${release[@]+"${release[@]}"} -cp "$libs/*" -d "$out/api" \
        "$out"/generated/com/materialize/workflows/internal/host/*.java \
        "$out"/generated/mz_workflows_contracts/*.java \
        "$out"/generated/mz_workflows_contracts/protocol/*.java
    "$javac" "${flags[@]}" -p "$libs" --patch-module com.materialize.workflows="$out/api" -d "$out/api" \
        api/module-info.java api/com/materialize/workflows/*.java api/com/materialize/workflows/internal/*.java
    # The examples see the compiled API only, as a named module.
    "$javac" "${flags[@]}" -p "$out/api:$libs" -d "$out/example" example/module-info.java example/shipping/*.java
    "$javac" "${flags[@]}" -p "$out/api:$libs" -d "$out/worker" worker/module-info.java worker/traces/*.java
}

mkdir -p build
libs="build/lib-$(digest < pom.xml)"
once "$libs" fetch

# Use the version Maven resolves for protobuf-java. Generated classes can compile
# against an older runtime and then fail when the first message loads.
jars=("$libs"/protobuf-java-[0-9]*.jar)
if [[ ${#jars[@]} != 1 || ! -f "${jars[0]}" ]]; then
    echo "Expected one protobuf-java runtime jar in $libs" >&2
    exit 1
fi
protobuf=${jars[0]##*/protobuf-java-}
protobuf=${protobuf%.jar}
if [[ -n "${PROTOC:-}" ]]; then
    compiler="$(command -v "$PROTOC")" || { echo "cannot find PROTOC=$PROTOC" >&2; exit 1; }
else
    case "$(uname -s) $(uname -m)" in
        "Linux x86_64") platform=linux-x86_64 ;;
        "Linux aarch64") platform=linux-aarch_64 ;;
        "Darwin arm64") platform=osx-aarch_64 ;;
        "Darwin x86_64") platform=osx-x86_64 ;;
        *) echo "Set PROTOC to a local compiler for protobuf-java $protobuf" >&2; exit 1 ;;
    esac
    tools="build/protoc-$protobuf-$platform"
    once "$tools" fetch_protoc
    compiler="$tools/protoc"
fi

# protoc reports the common release number without the Java major prefix.
version="$("$compiler" --version)"
if [[ "$version" != "libprotoc ${protobuf#*.}" ]]; then
    echo "$compiler reports $version, expected libprotoc ${protobuf#*.} for protobuf-java $protobuf." >&2
    echo "Unset PROTOC to use the matching Maven compiler or set it to a matching executable." >&2
    exit 1
fi
compiler_digest="$(digest < "$compiler")"
inputs="$(
    echo "$version $compiler_digest"
    "$javac" -version 2>&1
    echo "${JAVA_RELEASE:-}"
    find api example worker build.sh pom.xml \
        "${host[@]/#/../sdk-core/proto/}" "${contracts[@]/#/../proto/}" -type f -print0 \
        | xargs -0 shasum -a 256 | LC_ALL=C sort
)"
classes="build/classes-$(digest <<< "$inputs")"
once "$classes" compile
echo "$PWD/$classes"
echo "$PWD/$libs"
