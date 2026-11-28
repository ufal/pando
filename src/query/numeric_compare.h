#pragma once
// Ordering comparisons (< <= > >=) on attribute values. On a field declared numeric (corpus.info
// `numeric=`) two numbers compare as numbers (core/numeric_value.h); everything else, and every
// undeclared field, compares as strings (byte order), as before. `=` and `!=` stay string
// comparisons everywhere (CWB / Manatee `=` is a string match).
#include <string_view>

#include "core/numeric_value.h"
#include "query/ast.h"

namespace pando {

inline bool is_ordering_op(CompOp op) {
    return op == CompOp::LT || op == CompOp::LTE || op == CompOp::GT || op == CompOp::GTE;
}

inline bool ordered_compare(std::string_view a, CompOp op, std::string_view b, bool numeric) {
    long double x = 0, y = 0;
    if (numeric && parse_plain_number(a, x) && parse_plain_number(b, y)) {
        switch (op) {
            case CompOp::LT:  return x < y;
            case CompOp::LTE: return x <= y;
            case CompOp::GT:  return x > y;
            case CompOp::GTE: return x >= y;
            default:          return false;
        }
    }
    switch (op) {
        case CompOp::LT:  return a < b;
        case CompOp::LTE: return a <= b;
        case CompOp::GT:  return a > b;
        case CompOp::GTE: return a >= b;
        default:          return false;
    }
}

}  // namespace pando
