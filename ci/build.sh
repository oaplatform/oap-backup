#!/bin/sh
# Checks, tests and builds oap-backup inside the Docker build (see ../Dockerfile), reporting to TeamCity with service
# messages (https://www.jetbrains.com/help/teamcity/service-messages.html): a block per phase, clippy diagnostics as
# compilation errors, every test with its duration, the binary size as a statistic, and a build problem per failed
# check. The release build runs in the background, in its own target directory, while fmt, clippy and the tests run;
# its log is shown in its own block after them. Every check runs even when another one fails, so one build reports
# every problem; the script then exits 1 and fails the image build. On success the binary is copied to $1.
#
# VERSION names the build in the log. It may be a whole image reference (registry/oap-backup:24); only the tag after the
# last ':' is kept. TARGET_CPU sets -C target-cpu of the release binary on x86-64.
set -u

out="$1"
target="$(rustc -vV | sed -n 's/^host: //p')"
case "$target" in
x86_64-*) cpu="$TARGET_CPU" ;;
*) cpu=generic ;;
esac
# Test binaries with line tables only (panics keep file:line) and no incremental cache: full debug info makes the
# target directory several GB.
export CARGO_PROFILE_DEV_DEBUG=line-tables-only CARGO_INCREMENTAL=0
state="$(mktemp -d)"
# target/ is a cache mount shared by every build. Cargo decides by modification time whether the crate is up to date,
# and files copied into the image keep their times, so an older source could look built already: the crate's own
# files get the current time, the dependencies stay cached.
find src tests -type f -exec touch {} +
version="${VERSION:-dev}"
version="${version##*:}"
failed=""
# mawk reads a pipe in blocks and would hold every test result until nextest ends; -W interactive passes each line on
# as it arrives, so TeamCity shows the tests live. Other awks do that anyway and may not know the option.
live=""
if [ -z "$(awk -W interactive 'BEGIN { }' </dev/null 2>&1)" ]; then
    live="-W interactive"
fi

# The release build, alongside the checks: target/release-build keeps it off the build directory the checks lock.
release_dir=target/release-build
(
    RUSTFLAGS="-C target-cpu=$cpu" CARGO_TARGET_DIR="$release_dir" \
        cargo build --release --locked --color never --target "$target" --bin oap-backup >"$state/release.log" 2>&1
    echo $? >"$state/release.rc"
) &
release_pid=$!

# The text of a service message attribute: | ' [ ] and line breaks escaped.
tc() {
    printf '%s' "$1" | awk 'BEGIN { RS = "\001" } {
        gsub(/\|/, "||"); gsub(/'"'"'/, "|'"'"'"); gsub(/\r/, "|r"); gsub(/\n/, "|n"); gsub(/\[/, "|["); gsub(/\]/, "|]")
        printf "%s", $0 }'
}

problem() { # identity description
    echo "##teamcity[buildProblem identity='$1' description='$(tc "$2")']"
    failed="$failed $1"
    echo "$1: $2" >>"$state/problems"
}

# Ends a failed build. When the step fails, Docker repeats its last 10 output lines, so the plain summary written last
# is at least 10 lines long: a service message there would reach TeamCity twice.
fail() {
    echo "checks failed:$failed"
    lines=1
    while IFS= read -r line; do
        echo "  $line"
        lines=$((lines + 1))
    done <"$state/problems"
    while [ "$lines" -lt 11 ]; do
        echo "."
        lines=$((lines + 1))
    done
    exit 1
}

echo "##teamcity[message text='oap-backup $(tc "$version"), target-cpu $(tc "$cpu"); release build started']"

echo "##teamcity[blockOpened name='fmt' description='cargo fmt --check']"
unformatted="$(cargo fmt -- --check -l 2>&1)"
if [ $? -ne 0 ]; then
    echo "$unformatted"
    problem rustfmt "not formatted: $(echo "$unformatted" | tr '\n' ' ')"
fi
echo "##teamcity[blockClosed name='fmt']"

# Every diagnostic line of clippy (file:line:col: error: …) is a compilation error in TeamCity.
echo "##teamcity[compilationStarted compiler='clippy']"
{
    cargo clippy --all-targets --locked --color never --message-format=short -- -D warnings 2>&1
    echo $? >"$state/clippy.rc"
} | while IFS= read -r line; do
    echo "$line"
    case "$line" in
    *:[0-9]*:[0-9]*:\ error*|*:[0-9]*:[0-9]*:\ warning*|error:*)
        echo "##teamcity[message text='$(tc "$line")' status='ERROR']" ;;
    esac
done
echo "##teamcity[compilationFinished compiler='clippy']"
clippy="$(cat "$state/clippy.rc" 2>/dev/null)"
clippy="${clippy:-1}"
[ "$clippy" -eq 0 ] || problem clippy "clippy found problems (exit code $clippy)"

echo "##teamcity[blockOpened name='tests' description='cargo nextest run']"
echo "##teamcity[progressMessage 'tests']"
{
    cargo nextest run --locked --no-fail-fast --color never --status-level all --final-status-level fail \
        --failure-output immediate-final 2>&1
    echo $? >"$state/nextest.rc"
} | awk $live -v counts="$state/nextest.counts" -f ci/nextest-teamcity.awk
# A missing exit code or count counts as a failed run.
rc="$(cat "$state/nextest.rc" 2>/dev/null)"
rc="${rc:-1}"
set -- $(cat "$state/nextest.counts" 2>/dev/null || echo "0 0 0")
passed="$1" failures="$2"
if [ "$failures" -gt 0 ]; then
    problem tests "$failures of $((passed + failures)) tests failed"
elif [ "$rc" -ne 0 ]; then
    problem tests "cargo nextest run failed (exit code $rc) before reporting a test failure"
fi
if ! cargo test --doc --locked --color never 2>&1; then
    problem doctests "doctests failed"
fi
echo "##teamcity[blockClosed name='tests']"

echo "##teamcity[blockOpened name='release build' description='$(tc "$target, target-cpu $cpu")']"
echo "##teamcity[progressMessage 'release build']"
wait "$release_pid"
cat "$state/release.log"
rc="$(cat "$state/release.rc" 2>/dev/null)"
rc="${rc:-1}"
if [ "$rc" -ne 0 ]; then
    problem release "release build failed (exit code $rc)"
else
    cp "$release_dir/$target/release/oap-backup" "$out"
    echo "##teamcity[buildStatisticValue key='oapBackupBinaryBytes' value='$(wc -c <"$out" | tr -d ' ')']"
fi
echo "##teamcity[blockClosed name='release build']"

[ -z "$failed" ] || fail
