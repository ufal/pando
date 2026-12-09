#pragma once

// One compiled regex for attribute values (`[lemma=".*ness"]`, `= /…/`).
//
// Two engines, both UTF-8 aware (`.` is one character, not one byte):
//   RE2 (PANDO_USE_RE2) is tried first: linear time, 3-4x faster over a lexicon.
//   PCRE2 (always built in) takes what RE2 cannot compile (backreferences, lookaround), and
//   everything when the build has no RE2.
// `\w`, `\d` and `\s` are ASCII in both (no PCRE2_UCP); for letters of any script write `\p{L}`,
// `\p{Han}`. std::regex is not used: it works on bytes.
//
// Matching is const and thread-safe for both engines.

#include <memory>
#include <string>
#include <string_view>

#ifdef PANDO_USE_RE2
namespace re2 { class RE2; }
#endif

namespace pando {

struct Pcre2Code;   // pcre2_code behind a pointer (regex_engine.cpp)
struct Pcre2CodeDeleter { void operator()(Pcre2Code*) const; };

class Regex {
public:
    /// Throws std::runtime_error when the pattern compiles in neither engine (the message is PCRE2's).
    explicit Regex(const std::string& pattern);
    ~Regex();
    Regex(const Regex&) = delete;
    Regex& operator=(const Regex&) = delete;

    /// `full`: the whole value must match (CQL `[attr="…"]`); else a partial match.
    /// Throws when PCRE2 gives up on a pattern that backtracks without end.
    bool match(std::string_view value, bool full) const;
    /// "re2" or "pcre2" — which engine this pattern uses.
    const char* engine() const;

private:
#ifdef PANDO_USE_RE2
    std::unique_ptr<re2::RE2> re2_;
#endif
    std::unique_ptr<Pcre2Code, Pcre2CodeDeleter> pcre_;
};

/// The engines of this build: "re2+pcre2" or "pcre2", for build info.
const char* regex_engine_name();

}  // namespace pando
