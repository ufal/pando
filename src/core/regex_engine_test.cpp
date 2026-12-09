// core/regex_engine.h: one pattern language over RE2 and the PCRE2 second engine (UTF-8 aware both)
#include "core/regex_engine.h"

#include <cstdio>
#include <string>

static int fails = 0;
static void check(bool ok, const char* what) {
    if (!ok) { std::fprintf(stderr, "FAIL %s\n", what); ++fails; }
}

int main() {
    using pando::Regex;

    // RE2 path: a character is one `.`
    check(Regex("(.)(.)").match("走走", true), "RE2: two characters");
    check(!Regex("(.)").match("走走", true), "RE2: not one");
    check(std::string(Regex("a.c").engine()) == "re2" || std::string(Regex("a.c").engine()) == "pcre2", "plain pattern on an engine");

    // backreference: PCRE2 in UTF mode, `.` is a character (not a byte of UTF-8)
    const Regex red("(.)\\1");
    check(std::string(red.engine()) == "pcre2", "a backreference runs on PCRE2");
    check(red.match("走走", true), "走走 is a doubled character");
    check(red.match("看看", true) && red.match("好好", true), "看看, 好好");
    check(!red.match("大家", true), "大家 is not");
    check(!red.match("走", true), "走 alone is not");
    check(Regex("(\\p{Han})\\1").match("走走", true), "\\p{Han}");
    check(!Regex("(\\p{Han})\\1").match("aa", true), "\\p{Han} is not ASCII");
    check(Regex("(...)\\1").match("abcabc", true), "(...)\\1 on ASCII");
    check(!Regex("(...)\\1").match("走走", true), "(...)\\1 is no longer a byte count");
    check(Regex("(?i)(A)\\1").match("aA", true), "(?i)");
    check(!Regex("(?i)(A)\\1").match("ab", true), "(?i) negative");

    // full against partial match
    const Regex part("(a)\\1");
    check(part.match("xaay", false), "partial match inside");
    check(!part.match("xaay", true), "full match needs the whole value");
    check(Regex("(a|ab)\\1?c").match("abc", true), "full match backtracks to reach the end");

    // lookaround
    check(Regex("大(?!家)").match("大人", false) && !Regex("大(?!家)").match("大家", false), "lookahead");
    check(Regex("(?<=大)家").match("大家", false), "lookbehind");

    // \w stays ASCII, as in RE2 (write \p{L})
    check(!Regex("(\\w)\\1").match("走走", true), "\\w is ASCII");
    check(Regex("(\\p{L})\\1").match("走走", true), "\\p{L}");

    // not valid UTF-8 as a value: no match, no crash
    check(!red.match(std::string("\xff\xff"), true), "invalid UTF-8 value");

    // runaway pattern: an error, not a hang and not a silent non-match
    bool threw = false;
    try {
        Regex("(a+)+\\1$").match(std::string(40, 'a') + "c", false);
    } catch (const std::exception& e) {
        threw = std::string(e.what()).find("too complex") != std::string::npos;
    }
    check(threw, "a runaway pattern is reported");

    // a bad pattern
    threw = false;
    try { Regex("(\\1"); } catch (const std::runtime_error&) { threw = true; }
    check(threw, "invalid pattern throws");

    if (fails) return 1;
    std::puts("regex_engine_test: ok");
    return 0;
}
