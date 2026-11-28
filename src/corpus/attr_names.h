#pragma once
// Token attribute names that read as region attributes in queries. A region attribute is written
// struct_attr (`text_genre`, `s_id`); a token attribute `cw_feats` in an index that has a structure
// `cw` would shadow that structure's `feats` (token attributes are looked up first). pando-index
// warns and refuses such names unless forced (--allow-ambiguous-names).
#include <string>
#include <unordered_set>
#include <vector>

namespace pando {

/// The token attributes whose part before the first '_' is one of the structures.
inline std::vector<std::string> ambiguous_token_attr_names(const std::vector<std::string>& token_attrs,
                                                           const std::unordered_set<std::string>& structures) {
    std::vector<std::string> out;
    for (const auto& a : token_attrs) {
        const auto us = a.find('_');
        if (us == std::string::npos || us == 0 || us + 1 >= a.size()) continue;
        if (structures.count(a.substr(0, us))) out.push_back(a);
    }
    return out;
}

/// The token attributes with exactly the name of a region attribute (struct_attr): both are stored
/// under that name (.lex/.rev), so the index would be corrupt; never allowed.
inline std::vector<std::string> colliding_token_attr_names(const std::vector<std::string>& token_attrs,
                                                           const std::unordered_set<std::string>& region_attrs) {
    std::vector<std::string> out;
    for (const auto& a : token_attrs)
        if (region_attrs.count(a)) out.push_back(a);
    return out;
}

inline std::string token_attr_name_list(const std::vector<std::string>& names) {
    std::string m;
    for (const auto& a : names) {
        const auto us = a.find('_');
        m += "\n  " + a + "  (attribute '" + a.substr(us + 1) + "' of the structure '" + a.substr(0, us) + "')";
    }
    return m;
}

/// The message for names that only read as region attributes (forceable).
inline std::string ambiguous_token_attr_message(const std::vector<std::string>& names) {
    return "token attribute name(s) that read as region attributes (struct_attr) in queries:" +
           token_attr_name_list(names) +
           "\nRename them in the conversion (e.g. without '_'), or build anyway with --allow-ambiguous-names "
           "(fragile: a later attribute of that name on the structure would clash)";
}

/// The message for names that are region attributes too (not forceable).
inline std::string colliding_token_attr_message(const std::vector<std::string>& names) {
    return "token attribute name(s) equal to a region attribute of the same index (both would be stored "
           "under that name, so the index would be corrupt):" +
           token_attr_name_list(names) + "\nRename the token attribute(s) in the conversion";
}

}  // namespace pando
