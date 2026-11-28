// attr_names.h: token attributes named like region attributes (struct_attr)
#include "corpus/attr_names.h"

#include <cstdio>
#include <string>
#include <vector>

static int fails = 0;
static void check(bool ok, const char* what) {
    if (!ok) { std::fprintf(stderr, "FAIL %s\n", what); ++fails; }
}

int main() {
    using namespace pando;
    const std::vector<std::string> attrs{"form", "cw_feats", "proiel_id", "s_len", "_x", "text_"};
    const std::unordered_set<std::string> structures{"s", "text", "cw"};

    auto amb = ambiguous_token_attr_names(attrs, structures);
    check(amb == std::vector<std::string>({"cw_feats", "s_len"}), "prefix is a structure: cw_feats, s_len");

    // proiel_id: no structure 'proiel'; _x and text_: no struct/attr split
    check(ambiguous_token_attr_names({"proiel_id", "_x", "text_"}, structures).empty(), "no false alarms");

    auto col = colliding_token_attr_names(attrs, {"cw_feats", "text_lang"});
    check(col == std::vector<std::string>({"cw_feats"}), "exact clash with a region attribute");
    check(colliding_token_attr_names(attrs, {"cw_type"}).empty(), "other region attributes do not clash");

    check(ambiguous_token_attr_message({"cw_feats"}).find("attribute 'feats' of the structure 'cw'") != std::string::npos,
          "message names the region attribute");
    check(ambiguous_token_attr_message({"cw_feats"}).find("--allow-ambiguous-names") != std::string::npos,
          "ambiguous message says how to force");
    check(colliding_token_attr_message({"cw_feats"}).find("--allow-ambiguous-names") == std::string::npos,
          "collision message offers no force");

    if (fails) return 1;
    std::printf("attr_names: all as expected\n");
    return 0;
}
