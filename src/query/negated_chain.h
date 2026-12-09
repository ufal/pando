#pragma once

// `[A] !> [B]` keeps A, `[A] !< [B]` keeps B (as does `!=:layer` with its left side): the other token is
// not part of a hit, so nothing else in the chain can attach to it. Executed anyway, such a chain answered
// differently depending on which token the plan started from (github.com/ufal/pando/issues/7).

#include "query/ast.h"

#include <stdexcept>

namespace pando {

inline void reject_chain_through_excluded_token(const TokenQuery& tq) {
    for (size_t r = 0; r < tq.relations.size(); ++r) {
        const RelationType t = tq.relations[r].type;
        // the excluded token also has a neighbouring operator: after it (right side) or before it (left side)
        const bool right = (t == RelationType::NOT_GOVERNS || t == RelationType::NOT_EQUIV)
                           && r + 1 < tq.relations.size();
        const bool left = t == RelationType::NOT_GOV_BY && r > 0;
        if (right || left)
            throw std::runtime_error(
                "The token excluded by !>, !< or != is not part of the hit, so nothing else can be attached "
                "to it. Write the negation inside the token that stays, e.g. "
                "[upos=\"VERB\" & not child [deprel=\"obj\"]] > [] (a verb without an object) or "
                "[deprel=\"obj\" & not parent [upos=\"VERB\"]] > [] (an object not under a verb)");
    }
}

}  // namespace pando
