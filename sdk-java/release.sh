#!/usr/bin/env bash
# Test and package the SDK for this platform, then build and run the shipping example from the packages
# with Maven on the class path and with Gradle on the module path. Nothing is published. The result is a
# Maven repository in build/release/repository.
# It needs JDK 27, Maven, Gradle and the release build of sdk-core. build.sh lists the other settings.
set -euo pipefail
cd "$(dirname "$0")"

case "$(uname -s) $(uname -m)" in
    "Linux x86_64") platform=linux-x86_64 library=libmz_sdk_ffi.so ;;
    "Darwin arm64") platform=macos-aarch64 library=libmz_sdk_ffi.dylib ;;
    *)
        echo "there is no release for $(uname -s) $(uname -m)" >&2
        exit 1
        ;;
esac
core="../sdk-core/target/release/$library"
if [[ ! -f "$core" ]]; then
    echo "$core is missing: build mz-sdk-ffi in release mode first" >&2
    exit 1
fi
command -v gradle > /dev/null || { echo "gradle is not on the PATH" >&2; exit 1; }

export JAVA_RELEASE=27
unset JAVA_CONSUMER
bash test.sh
built="$(bash build.sh)"
{ read -r classes; read -r _; } <<< "$built"

# Only the version of the project itself has this indentation.
version="$(sed -n 's:^  <version>\(.*\)</version>$:\1:p' pom.xml)"
jar="${JAVA_HOME:+$JAVA_HOME/bin/}jar"
out="$PWD/build/release"
rm -rf "$out"
artifacts="$out/repository/com/materialize/workflows/$version"
native="$out/native/META-INF/com.materialize.workflows/$platform"
mkdir -p "$artifacts" "$native"

cp pom.xml "$artifacts/workflows-$version.pom"
"$jar" --create --file "$artifacts/workflows-$version.jar" --module-version "$version" -C "$classes/api" .
"$jar" --create --file "$artifacts/workflows-$version-javadoc.jar" -C build/tests/doc .
cp "$core" "$native/"
# Protobuf is an automatic module, and resolving one resolves all others on the module path. So the
# platform jar needs a module name, and no module has to require it.
echo "Automatic-Module-Name: com.materialize.workflows.natives.${platform//-/_}" > "$out/manifest"
"$jar" --create --file "$artifacts/workflows-$version-$platform.jar" --manifest "$out/manifest" -C "$out/native" .
for file in "$artifacts"/*; do
    shasum -a 1 "$file" | cut -c1-40 > "$file.sha1"
done

for consumer in maven gradle; do
    cp -R "consumers/$consumer" "$out/$consumer"
    mkdir -p "$out/$consumer/src/main/java"
    cp -R example/shipping "$out/$consumer/src/main/java/"
done
cp example/module-info.java "$out/gradle/src/main/java/"

# Both tools keep their downloads in build/. Maven also keeps a copy of the SDK, which would hide this one.
rm -rf build/m2/com/materialize
mvn -q -B -Dmaven.repo.local="$PWD/build/m2" -f "$out/maven/pom.xml" package
gradle -q --no-daemon --gradle-user-home "$PWD/build/gradle-home" -p "$out/gradle" installDist

# A library with a different ABI must fail before any of its other symbols are used.
echo 'unsigned int mz_abi_version(void) { return 0; }' | cc -x c -shared -fPIC -o "$out/bad-$library" -
for consumer in maven gradle; do
    JAVA_CONSUMER=$consumer bash export.sh "$out/$consumer.pb" > /dev/null
    cmp "$out/$consumer.pb" build/tests/shipping.pb
    # An explicit library takes precedence, including when a compatible platform jar is present.
    if JAVA_TOOL_OPTIONS="-Dcom.materialize.workflows.library=$out/bad-$library" JAVA_CONSUMER=$consumer \
        bash export.sh "$out/override.pb" > "$out/override.log" 2>&1; then
        echo "the $consumer consumer ignored the library property" >&2
        exit 1
    fi
    if ! grep -q "has ABI version 0" "$out/override.log"; then
        cat "$out/override.log" >&2
        exit 1
    fi
    echo "the $consumer consumer built the shipping artifact"
done
echo "packaged $out/repository"
