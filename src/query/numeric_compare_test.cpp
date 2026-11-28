// numeric_compare.h / core/numeric_value.h: ordering comparisons on fields declared numeric
#include "query/numeric_compare.h"

#include <cstdio>

static int fails = 0;
static void check(bool ok, const char* what) {
    if (!ok) { std::fprintf(stderr, "FAIL %s\n", what); ++fails; }
}

int main() {
    using namespace pando;
    long double x = 0;
    check(parse_plain_number("10", x) && x == 10, "10");
    check(parse_plain_number("-3", x) && x == -3, "-3");
    check(parse_plain_number("+1", x) && x == 1, "+1");
    check(parse_plain_number("007", x) && x == 7, "007");
    check(parse_plain_number("2.5", x) && x == 2.5L, "2.5");
    check(!parse_plain_number("", x), "empty is no number");
    check(!parse_plain_number("_", x), "_ is no number");
    check(!parse_plain_number("abc", x), "text is no number");
    check(!parse_plain_number("1e3", x), "no exponent");
    check(!parse_plain_number("1,5", x), "no decimal comma");
    check(!parse_plain_number(" 3", x) && !parse_plain_number("3 ", x), "no spaces");
    check(!parse_plain_number("3.", x) && !parse_plain_number(".", x) && !parse_plain_number("-", x), "incomplete");

    // declared numeric, both numbers: as numbers
    check(ordered_compare("10", CompOp::GT, "9", true), "10 > 9 numerically");
    check(!ordered_compare("100", CompOp::LT, "50", true), "100 < 50 is false numerically");
    check(ordered_compare("2.5", CompOp::LTE, "2.5", true), "2.5 <= 2.5");
    check(ordered_compare("-3", CompOp::LT, "2", true), "-3 < 2");
    // declared numeric, one side not a number: as strings
    check(ordered_compare("_", CompOp::GT, "9", true), "_ > 9 as strings");
    check(ordered_compare("abc", CompOp::GT, "9", true), "abc > 9 as strings");
    // not declared: as strings, as before
    check(!ordered_compare("10", CompOp::GT, "9", false), "10 > 9 is false as strings");
    check(ordered_compare("100", CompOp::LT, "50", false), "100 < 50 as strings");

    check(is_ordering_op(CompOp::LT) && is_ordering_op(CompOp::GTE), "ordering ops");
    check(!is_ordering_op(CompOp::EQ) && !is_ordering_op(CompOp::NEQ) && !is_ordering_op(CompOp::REGEX),
          "= != and regex are not numeric");

    if (fails) return 1;
    std::printf("numeric_compare: all as expected\n");
    return 0;
}
