# Turns the output of `cargo nextest run --color never --status-level all --failure-output immediate-final` into
# TeamCity test service messages, passing every line through unchanged.
#
#   PASS [   0.008s] (1/8) my-crate::api_test some_test       -> testStarted, testFinished duration=8
#   FAIL [   0.008s] (4/8) my-crate::api_test other_test      -> testStarted, testFailed, testFinished
#     (the indented stdout/stderr block that follows a failure becomes the details of testFailed)
#   SKIP [         ] (───) my-crate::load load                 -> testIgnored
#
# A test is named <binary>.<test> under one suite per crate: my-crate::api_test some_test is the test
# api_test.some_test of the suite my-crate, a unit test my-crate text::tests::durations is text.tests.durations.
# PASS and LEAK pass; SKIP is ignored; FAIL, TIMEOUT, ABORT, SIG*, LEAK-FAIL and any other final status fail.
# Lines after the Summary repeat the failures and are only passed through.
#
# With -v counts=FILE it writes "passed failed ignored" to FILE at the end.

function tc(s) {
    gsub(/\|/, "||", s)
    gsub(/'/, "|'", s)
    gsub(/\r/, "|r", s)
    gsub(/\n/, "|n", s)
    gsub(/\[/, "|[", s)
    gsub(/\]/, "|]", s)
    return s
}

function msg(text) {
    print "##teamcity[" text "]"
    fflush()
}

function open_suite(name) {
    if (suite == name) return
    close_suite()
    suite = name
    msg("testSuiteStarted name='" tc(suite) "'")
}

function close_suite() {
    if (suite != "") msg("testSuiteFinished name='" tc(suite) "'")
    suite = ""
}

# Sets crate and test from the binary id and the test name of a status line.
function name_of(binary, test,    i) {
    i = index(binary, "::")
    if (i > 0) {
        crate = substr(binary, 1, i - 1)
        test = substr(binary, i + 2) "::" test
    } else {
        crate = binary
    }
    gsub(/::/, ".", test)
    gsub(/\//, ".", test)
    full = test
}

# The test whose failure output is being collected, if any, is reported now.
function flush_failure(    message, n, lines, i, details) {
    if (failing == "") return
    details = failure
    if (length(details) > 4000) details = substr(details, 1, 4000) "\n…"
    message = failing_status
    n = split(failure, lines, "\n")
    for (i = 1; i < n; i++) {
        if (lines[i] ~ /panicked at /) {
            message = lines[i + 1]
            sub(/^ +/, "", message)
            break
        }
    }
    msg("testFailed name='" tc(failing) "' message='" tc(message) "' details='" tc(details) "'")
    msg("testFinished name='" tc(failing) "' duration='" failing_ms "'")
    failing = ""
    failure = ""
}

function millis(text) {
    gsub(/[^0-9.]/, "", text)
    return int(text * 1000 + 0.5)
}

BEGIN {
    suite = ""
    failing = ""
    done = 0
    passed = 0
    failed = 0
    ignored = 0
}

{
    print
    fflush()
}

done { next }

/^ +Summary \[/ {
    flush_failure()
    done = 1
    next
}

# A status line: STATUS [ time ] (n/m) binary test
/^ +[A-Z][A-Z0-9-]* \[[^]]*\] \([^)]*\) [^ ]+ / {
    line = $0
    sub(/^ +/, "", line)
    status = substr(line, 1, index(line, " ") - 1)
    if (status == "START" || status == "SLOW" || status == "RETRY" || status == "TRY") next
    flush_failure()
    bracket = substr(line, index(line, "[") + 1)
    time = substr(bracket, 1, index(bracket, "]") - 1)
    rest = substr(bracket, index(bracket, "]") + 2)
    rest = substr(rest, index(rest, ") ") + 2)
    binary = substr(rest, 1, index(rest, " ") - 1)
    name_of(binary, substr(rest, index(rest, " ") + 1))
    open_suite(crate)
    if (status == "SKIP") {
        msg("testIgnored name='" tc(full) "' message='ignored'")
        ignored++
        next
    }
    msg("testStarted name='" tc(full) "'")
    if (status == "PASS" || status == "LEAK") {
        msg("testFinished name='" tc(full) "' duration='" millis(time) "'")
        passed++
        next
    }
    failed++
    failing = full
    failing_status = status
    failing_ms = millis(time)
    next
}

# The output block of a failing test: indented lines until the next status line.
failing != "" {
    if ($0 ~ /^(─)+$/) { flush_failure(); next }
    text = $0
    sub(/^    /, "", text)
    failure = failure text "\n"
}

END {
    flush_failure()
    close_suite()
    if (counts != "") print passed " " failed " " ignored > counts
}
