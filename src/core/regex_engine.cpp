#include "core/regex_engine.h"

#include <stdexcept>

#ifdef PANDO_USE_RE2
#include <re2/re2.h>
#endif
#define PCRE2_CODE_UNIT_WIDTH 8
#include <pcre2.h>

namespace pando {

struct Pcre2Code { pcre2_code* code = nullptr; };
void Pcre2CodeDeleter::operator()(Pcre2Code* p) const {
    if (p) { pcre2_code_free(p->code); delete p; }
}

namespace {
/// Backtracking steps one match may take before it is given up (a runaway pattern such as `(a+)+$`).
constexpr uint32_t kPcreMatchLimit = 20'000'000;

std::string pcre_error_text(int rc) {
    PCRE2_UCHAR buf[256];
    return pcre2_get_error_message(rc, buf, sizeof buf) > 0 ? std::string(reinterpret_cast<char*>(buf))
                                                            : "error " + std::to_string(rc);
}

/// Per-thread match state: matching is const and threads share one Regex.
struct PcreThreadState {
    pcre2_match_data* md = nullptr;
    pcre2_match_context* mc = nullptr;
    pcre2_jit_stack* js = nullptr;
    PcreThreadState() {
        md = pcre2_match_data_create(1, nullptr);
        mc = pcre2_match_context_create(nullptr);
        pcre2_set_match_limit(mc, kPcreMatchLimit);
        js = pcre2_jit_stack_create(32 * 1024, 1024 * 1024, nullptr);
        pcre2_jit_stack_assign(mc, nullptr, js);
    }
    ~PcreThreadState() {
        pcre2_jit_stack_free(js);
        pcre2_match_context_free(mc);
        pcre2_match_data_free(md);
    }
};
}  // namespace

Regex::Regex(const std::string& pattern) {
#ifdef PANDO_USE_RE2
    RE2::Options o;
    o.set_log_errors(false);   // unsupported constructs go to PCRE2 quietly
    o.set_encoding(RE2::Options::EncodingUTF8);
    auto r = std::make_unique<re2::RE2>(pattern, o);
    if (r->ok()) {
        re2_ = std::move(r);
        return;
    }
#endif
    // Backreferences, lookaround, and (in a build without RE2) everything: PCRE2 in UTF mode, so `.`
    // is a character here too. No UCP: `\w` stays ASCII, as in RE2.
    int err = 0;
    PCRE2_SIZE off = 0;
    pcre2_code* c = pcre2_compile(reinterpret_cast<PCRE2_SPTR>(pattern.data()), pattern.size(), PCRE2_UTF, &err,
                                  &off, nullptr);
    if (!c)
        throw std::runtime_error("invalid regular expression /" + pattern + "/: " + pcre_error_text(err)
                                 + " (at " + std::to_string(off) + ")");
    pcre2_jit_compile(c, PCRE2_JIT_COMPLETE);   // no JIT on this platform: the interpreter does it
    pcre_ = std::unique_ptr<Pcre2Code, Pcre2CodeDeleter>(new Pcre2Code{c});
}

Regex::~Regex() = default;

bool Regex::match(std::string_view value, bool full) const {
#ifdef PANDO_USE_RE2
    if (re2_) {
        // re2::StringPiece, not std::string_view: where RE2 is built against an Abseil whose string_view is its own class
        // (Debian's), RE2 does not take a std::string_view; StringPiece is whatever RE2's string type is
        const re2::StringPiece text(value.data(), value.size());
        return full ? RE2::FullMatch(text, *re2_) : RE2::PartialMatch(text, *re2_);
    }
#endif
    static thread_local PcreThreadState st;
    const uint32_t opts = full ? (PCRE2_ANCHORED | PCRE2_ENDANCHORED) : 0;
    const int rc = pcre2_match(pcre_->code, reinterpret_cast<PCRE2_SPTR>(value.data()), value.size(), 0, opts,
                               st.md, st.mc);
    if (rc >= 0) return true;   // 0: a match with no room for groups (we keep none)
    if (rc == PCRE2_ERROR_NOMATCH) return false;
    if (rc <= PCRE2_ERROR_UTF8_ERR1 && rc >= PCRE2_ERROR_UTF8_ERR21) return false;   // not valid UTF-8: no match
    throw std::runtime_error("regular expression too complex for the value \"" + std::string(value.substr(0, 40))
                             + "\": " + pcre_error_text(rc) + " (a pattern with nested repeats can take "
                             "exponential time; simplify it)");
}

const char* Regex::engine() const {
#ifdef PANDO_USE_RE2
    if (re2_) return "re2";
#endif
    return "pcre2";
}

const char* regex_engine_name() {
#ifdef PANDO_USE_RE2
    return "re2+pcre2";
#else
    return "pcre2";
#endif
}

}  // namespace pando
