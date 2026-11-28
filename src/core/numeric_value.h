#pragma once
// Numbers in attribute values, for fields declared numeric (corpus.info `numeric=`) and int().
// A number is an optional sign, digits and an optional decimal part: "-3", "2.5", "007", "+1".
// Nothing else counts ("_", "", "1e3", "1,5", " 3", "3 "): such values are compared as strings.
// Parsed by hand, so the result does not depend on the C locale's decimal point.
#include <string_view>

namespace pando {

inline bool parse_plain_number(std::string_view s, long double& out) {
    size_t i = 0;
    bool neg = false;
    if (i < s.size() && (s[i] == '+' || s[i] == '-')) neg = s[i++] == '-';
    long double v = 0;
    size_t digits = 0;
    while (i < s.size() && s[i] >= '0' && s[i] <= '9') {
        v = v * 10 + (s[i++] - '0');
        ++digits;
    }
    if (i < s.size() && s[i] == '.') {
        ++i;
        long double scale = 0.1L;
        size_t frac = 0;
        while (i < s.size() && s[i] >= '0' && s[i] <= '9') {
            v += (s[i++] - '0') * scale;
            scale /= 10;
            ++frac;
        }
        if (frac == 0) return false;   // "3." is not a number
        digits += frac;
    }
    if (digits == 0 || i != s.size()) return false;
    out = neg ? -v : v;
    return true;
}

}  // namespace pando
