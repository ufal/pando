#pragma once

#include "core/types.h"
#include <cstdint>
#include <functional>
#include <string>
#include <vector>
#include <memory>
#include <variant>

namespace pando {

class PositionSet;   // subcorpus/position_set.h

// ── Relation types between query tokens ─────────────────────────────────

enum class RelationType {
    SEQUENCE,        // [] []   — adjacent in text
    GOVERNS,         // [] > [] — head governs dependent
    GOVERNED_BY,     // [] < [] — dependent governed by head
    TRANS_GOVERNS,   // [] >> []
    TRANS_GOV_BY,    // [] << []
    NOT_GOVERNS,     // [] !> []
    NOT_GOV_BY,      // [] !< []
    SIBLING,         // [] ~ []  — the same (direct) head, two different tokens; symmetric
    EQUIV,           // [] =:X []  — in the same class of the equivalence layer X (relation_decl.h)
    NOT_EQUIV,       // [] !=:X [] — the first token without such a class-mate
};

// ── Comparison operators ────────────────────────────────────────────────

enum class CompOp {
    EQ,       // =
    NEQ,      // !=
    LT,       // <
    GT,       // >
    LTE,      // <=
    GTE,      // >=
    REGEX,    // = /pattern/
    IN,       // internal: the token is one of AttrCondition::in_positions (a cross-statement
              // alignment `:: eng.s_tuid = nld.s_tuid` with `eng` bound by an earlier statement)
};

// ── Structural relation types for nested conditions ───────────────────────

enum class StructRelType {
    CHILD,       // direct child (head→dependent)
    PARENT,      // direct parent (dependent→head)
    SIBLING,     // same head
    DESCENDANT,  // transitive child
    ANCESTOR,    // transitive parent
    // order relations (no dependency index needed)
    NEXT,        // the token directly after
    PREV,        // the token directly before
    AFTER,       // a later token in the same sentence
    BEFORE,      // an earlier token in the same sentence
    // the sentence's dependency tree (no notation of their own; PML-TQ's a-root)
    TREE_WORDS,  // the words of the token's sentence that are in the tree (root words and words with a head)
    TREE_ROOTS,  // the root words of the token's sentence
};

// ── A single attribute condition inside [] ──────────────────────────────

struct AttrCondition {
    std::string attr;        // e.g. "upos", "lemma", "feats/Number"
    CompOp op = CompOp::EQ;
    std::string value;       // string/regex value
    bool case_insensitive = false;       // %c flag
    bool diacritics_insensitive = false; // %d flag

    // #25: Pre-resolved lexicon ID for EQ comparisons (populated by compile_conditions).
    // When >= 0, check_leaf uses integer comparison instead of string comparison.
    int32_t resolved_id = -1;  // -1 = UNKNOWN_LEX = not resolved

    // RG-5f / Stage 1: multivalue component id (mv_lookup on .mv.lex) for EQ/NEQ.
    // When >= 0 and .mv.fwd is loaded, check_leaf tests membership in the sorted
    // forward set; when == UNKNOWN_LEX (-1), mv_lookup missed (unknown component).
    int32_t resolved_mv_component_id = -1;

    // A regex (also `!= /re/`) or a `%c` / `%d` comparison on a multivalue attribute,
    // pre-resolved (compile_conditions) to the sorted .mv.lex component ids that
    // satisfy it: each component is matched on its own, never the joined "a|b" value.
    // A token holds when any component is in the set (`!=`: none is).
    std::vector<int32_t> mv_id_set;
    bool mv_id_set_resolved = false;

    // P1.5 / P1.6: `%c` / `%d` EQ/NEQ and REGEX on a positional attr, pre-resolved
    // (compile_conditions) to the sorted lexicon ids that satisfy the value: folded
    // value == folded query, or regex match. check_leaf then tests id membership
    // (negated for NEQ) instead of folding / regex-matching the token string per
    // position; estimates and resolution use the ids' `.rev` counts and postings.
    std::vector<int32_t> id_set;
    bool id_set_resolved = false;
    /// Σ .rev counts of id_set (set with it by compile_conditions; -1 = not known):
    /// the planner asks for a token's cardinality many times per query.
    int64_t id_set_total = -1;

    // nvals(attr) op N — cardinality of explicit pipe-separated MV values (and region overlap).
    // When true, `op` compares the computed count to `nvals_compare` (integer RHS).
    bool is_nvals = false;
    int64_t nvals_compare = 0;

    // When op==REGEX: if true, match the whole token string (RE2::FullMatch / std::regex_match);
    // if false, substring match (RE2::PartialMatch / std::regex_search). Quoted-string CWB-style
    // heuristics set this instead of wrapping the pattern in ^$.
    bool regex_full_match = false;

    /// op == NEQ with a regex value (`attr != /re/`, or a quoted pattern as in CQP:
    /// `attr != ".*e.*"`): the token's value does NOT match `value` (same matching
    /// rules as REGEX, incl. regex_full_match). compile_conditions resolves the
    /// matching ids into id_set, so the NEQ + id-set paths negate it.
    bool neq_regex = false;

    /// Set by compile_conditions: an ordering comparison (< <= > >=) on a field declared numeric
    /// (query/numeric_compare.h: as numbers when both sides are numbers, else as strings).
    bool numeric = false;

    /// Set by compile_conditions when the leaf reads a plain positional attribute
    /// (not multivalue, not a feats sub-key): that attribute (a `const
    /// PositionalAttr*`) and the corpus it belongs to, so check_leaf skips the
    /// per-call name normalisation and lookups.
    const void* plain_attr = nullptr;
    const void* plain_attr_corpus = nullptr;

    /// op == IN: the sorted token positions that satisfy the condition (set by
    /// QueryExecutor::bind_external_alignment; `value` then only describes it).
    std::shared_ptr<const std::vector<CorpusPos>> in_positions;
    /// op == IN, alternatively: the token lies in one of these regions (sorted region
    /// rows of structure `in_region_struct`); `in_region_tokens` = their tokens in all,
    /// for the planner. Checked per token, or expanded to the regions' tokens when the
    /// planner starts from this condition.
    std::shared_ptr<const std::vector<int64_t>> in_regions;
    std::string in_region_struct;
    size_t in_region_tokens = 0;
    /// op == IN, alternatively: the token lies in this subcorpus (EF-12, subcorpus/restrict.h)
    std::shared_ptr<const PositionSet> in_set;
};

// ── Boolean combination of conditions ───────────────────────────────────

enum class BoolOp { AND, OR };

struct ConditionNode;
using ConditionPtr = std::shared_ptr<ConditionNode>;

struct ConditionNode {
    // Leaf: single attribute condition
    // Branch: boolean combination
    // Structural: nested condition on related positions
    bool is_leaf = true;

    // Leaf fields
    AttrCondition leaf;

    // Branch fields
    BoolOp       bool_op = BoolOp::AND;
    ConditionPtr left;
    ConditionPtr right;

    // Structural relation condition fields (is_leaf=false, left=nullptr, right=nullptr)
    bool is_structural = false;
    bool struct_negated = false;      // true for [not child [...]]
    StructRelType struct_rel;
    ConditionPtr  nested_conditions;  // conditions that the related token must satisfy
    std::string   nested_name;        // optional name for the nested token (for :: constraints)

    // Count condition fields (is_leaf=false, is_structural=false, is_count=true)
    // count(child[upos="ADJ"]) >= 3  — count related positions matching a filter
    bool is_count = false;
    StructRelType count_rel;          // which relation to count over (CHILD, DESCENDANT, ...)
    ConditionPtr  count_filter;       // optional filter on the related positions (null = count all)
    CompOp        count_op = CompOp::EQ;
    int64_t       count_value = 0;

    static ConditionPtr make_leaf(AttrCondition c) {
        auto n = std::make_shared<ConditionNode>();
        n->is_leaf = true;
        n->leaf = std::move(c);
        return n;
    }
    static ConditionPtr make_branch(BoolOp op, ConditionPtr l, ConditionPtr r) {
        auto n = std::make_shared<ConditionNode>();
        n->is_leaf = false;
        n->bool_op = op;
        n->left = std::move(l);
        n->right = std::move(r);
        return n;
    }
    static ConditionPtr make_structural(StructRelType rel, ConditionPtr nested, const std::string& name = "", bool negated = false) {
        auto n = std::make_shared<ConditionNode>();
        n->is_leaf = false;
        n->is_structural = true;
        n->struct_negated = negated;
        n->struct_rel = rel;
        n->nested_conditions = std::move(nested);
        n->nested_name = name;
        return n;
    }
    static ConditionPtr make_count(StructRelType rel, ConditionPtr filter, CompOp op, int64_t value) {
        auto n = std::make_shared<ConditionNode>();
        n->is_leaf = false;
        n->is_count = true;
        n->count_rel = rel;
        n->count_filter = std::move(filter);
        n->count_op = op;
        n->count_value = value;
        return n;
    }
};

// ── Repetition constants ────────────────────────────────────────────────

static constexpr int REPEAT_UNBOUNDED = 100;  // practical cap for {n,} and +

// ── A single query token ────────────────────────────────────────────────

// ── Region anchor types ──────────────────────────────────────────────────

enum class RegionAnchorType {
    NONE,          // normal token — occupies a position
    REGION_START,  // <s> — zero-width, binds to next token's position
    REGION_END,    // </s> — zero-width, binds to previous token's position
};

/// Suffix clauses on `<region ...>` (any order, whitespace-separated): rchild(vp), rcontains(vp), contains(vp).
/// (`child` is reserved for dependency relations in `[]`, not region-tree parent.)
enum class AnchorRegionClauseKind {
    RchildOf,    // rchild(vp) — immediate parent row == region bound as vp (.par)
    RcontainsOf, // rcontains(vp) — vp is in this row's subtree (.par ancestry)
    Contains,    // contains(vp) — this row's span geometrically contains vp's span
};

struct AnchorRegionClause {
    AnchorRegionClauseKind kind = AnchorRegionClauseKind::RchildOf;
    std::string            peer_label;
};


/// A region anchor's attribute value may list alternatives (`<l tuid="a"|"b">`, `<l tuid in ("a", "b")>`): kept in
/// one string, joined by this separator.
constexpr char kAnchorValueSep = '\x1f';

/// True iff `actual` equals the wanted value, or one of its alternatives. `mv`: the attribute is multivalue
/// (`u2|u1` on one region, n:n alignment): then it is enough that one of its components does.
inline bool anchor_value_matches(std::string_view actual, std::string_view wanted, bool mv = false) {
    if (mv && actual.find('|') != std::string_view::npos) {
        if (anchor_value_matches(actual, wanted, false)) return true;
        size_t from = 0;
        while (from <= actual.size()) {
            size_t to = actual.find('|', from);
            if (to == std::string_view::npos) to = actual.size();
            if (to > from && anchor_value_matches(actual.substr(from, to - from), wanted, false)) return true;
            from = to + 1;
        }
        return false;
    }
    if (wanted.find(kAnchorValueSep) == std::string_view::npos) return actual == wanted;
    size_t from = 0;
    while (from <= wanted.size()) {
        size_t to = wanted.find(kAnchorValueSep, from);
        if (to == std::string_view::npos) to = wanted.size();
        if (actual == wanted.substr(from, to - from)) return true;
        from = to + 1;
    }
    return false;
}

struct QueryToken {
    std::string    name;              // optional label (e.g. "verb:")
    ConditionPtr   conditions;        // may be null (empty token [])
    /// `head:dep_subtree(src)` — derived binding: dependency subtree rooted at token `src` (head + descendants).
    bool           is_dep_subtree = false;
    std::string    dep_subtree_source; // token label for resolve_name (same query or prior Last); may also match a session named query
    int            min_repeat = 1;    // {min,max} repetition; default 1,1 = exact single token
    int            max_repeat = 1;    // REPEAT_UNBOUNDED for {n,} and +

    // Region boundary anchor (zero-width, does not consume a position)
    RegionAnchorType anchor = RegionAnchorType::NONE;
    std::string      anchor_region;   // region name, e.g. "s", "text", "np"
    std::vector<std::pair<std::string, std::string>> anchor_attrs;  // <text genre="book"> → {{"genre","book"}}
    /// Optional peer clauses: <node contains(vp) type="NP" rchild(pp)> — AND of all.
    std::vector<AnchorRegionClause> anchor_region_clauses;
    /// `<err …> where MM, NN`: names of previously-bound match sets that this
    /// anchor must intersect. AND semantics. Resolved by the CLI driver before
    /// the query is handed to the executor — the executor sees `where_positions`
    /// (one sorted vector of token positions per ref).
    std::vector<std::string> where_refs;
    std::vector<std::vector<CorpusPos>> where_positions;

    /// A bare "string" / /regex/ token: [form=… | contr_form=…]+ (one hit per run of a
    /// contraction's tokens); without a contr_form attribute the executor reads it
    /// as the one-token [form=…] (as CQP does).
    bool bare_string = false;
    bool bare_repeat_given = false;   // `"s"{2}`, `"s"?`: that repetition, not the run

    bool has_repetition() const { return min_repeat != 1 || max_repeat != 1; }
    bool is_anchor() const { return anchor != RegionAnchorType::NONE; }
};

// ── A relation edge between two tokens in the query chain ───────────────

struct QueryRelation {
    RelationType type;
    // A relation layer (`[A] >:deps [B]`, relation_layer.h); empty = the basic tree. With `label` the edge's label
    // must equal it (`>:head:nsubj`, `>:deps:"nsubj:pass"`).
    std::string layer;
    std::string label;
};

// ── Global filter (#12): :: match.region_attr op value, or a.attr = b.attr ───

struct GlobalRegionFilter {
    std::string anchor_name;   // token name to resolve position (empty → match.first_pos)
    std::string region_attr;   // e.g. "text_year" (region type + attr)
    CompOp      op = CompOp::EQ;
    std::string value;
    /// CQL-REGION-PATTERN: `value` is a pattern (as for token attributes: a quoted value
    /// with metacharacters, or `/…/`); op EQ = must match, NEQ = must not match.
    /// `regex_full`: whole value (quoted form) vs substring (`/…/`, anchor with ^…$).
    bool        regex = false;
    bool        regex_full = false;
    /// P4.14: a restriction computed before execution (`within s having COND` → the
    /// sentences containing COND): sorted, disjoint, inclusive position intervals.
    /// When set, region_attr / op / value are unused: a match passes when its first
    /// position lies in one of the intervals.
    std::shared_ptr<const std::vector<std::pair<int64_t, int64_t>>> positions;
    /// The same restriction tested per hit (`within s_tuid having COND` for a page: the hit's class has a COND
    /// token), so a page does not wait for the whole restriction; a match passes when test(first position).
    std::shared_ptr<const std::function<bool(int64_t)>> test;
    bool computed() const { return positions || test; }
};

struct GlobalAlignmentFilter {
    std::string name1, attr1;
    std::string name2, attr2;
    /// EQ (`:: a.x = b.x`, also the alignment joins) or NEQ (`:: a.x != b.x`: checked per hit only, no join)
    CompOp op = CompOp::EQ;
    /// Set once per query by QueryExecutor::execute: attr1 / attr2 normalised, and whether the corpus has both.
    /// apply_global_filters runs per hit and otherwise redoes this for every hit. Anything that changes attr1 /
    /// attr2 afterwards clears names_resolved.
    bool names_resolved = false;
    bool names_supported = false;
    std::string norm1, norm2;
};

// :: distance(a, b) < 5, :: f(a.lemma) >= 100, :: depth(a) > depth(b), :: contains(s, np) = 1
enum class GlobalFunctionType {
    DISTANCE,
    DISTABS,
    STRLEN,
    FREQ,
    YEAR,
    CENTURY,
    DECADE,
    MONTH,
    WEEK,
    DAY,
    EARLIEST,   // the year of a date's first day (core/dates)
    LATEST,     // the year of its last day
    NCHILDREN,
    DEPTH,
    NDESCENDANTS,
    NVALS,
    /// int(a.attr): the value as a whole number, as CWB's int() (decimals cut off: int("2.7") = 2);
    /// a value that is not a number (core/numeric_value.h) fails the comparison
    INT,
    /// :: tcnt(label) — token count for a named region anchor or dep_subtree binding
    TCNT,
    GAPS,      // gaps(x): breaks in x's token positions (0 = contiguous; dep_subtree > 0 = non-projective)
    /// Layer A: B's token span ⊆ A's span (both args = named region bindings).
    CONTAINS,
    /// Layer B (nested + `.par`): child row's parent id == parent's region index.
    RCHILD,
    /// Layer B: parent dominates child on `.par` tree (transitive; reflexive).
    RCONTAINS,
    /// Geolocations (core/geo.h): lat(x), lon(x) of a location value; geodist(x, lat, lon) or
    /// geodist(x, y) in km. Compared as decimals.
    LAT,
    LON,
    GEODIST
};

/// Functions whose value is a decimal number (compared with GlobalFunctionFilter::dbl_value).
inline bool is_geo_function(GlobalFunctionType f) {
    return f == GlobalFunctionType::LAT || f == GlobalFunctionType::LON || f == GlobalFunctionType::GEODIST;
}

// A single function call: func(args...)
struct GlobalFuncCall {
    GlobalFunctionType func;
    std::vector<std::string> args;  // token names or name.attr specs (numbers for geodist)
};

struct GlobalFunctionFilter {
    GlobalFuncCall lhs;                     // left-hand side: always a function call
    CompOp op = CompOp::EQ;
    int64_t int_value = 0;                  // numeric RHS (used when !rhs_func)
    double dbl_value = 0;                   // the same number as written (50.5): for decimal comparisons
    bool rhs_is_decimal = false;            // the RHS number has a decimal part
    bool has_rhs_func = false;              // true when RHS is a function call
    GlobalFuncCall rhs;                     // right-hand side function (when has_rhs_func)
};

// ── Structural containment operators ──────────────────────────────────────

struct ContainingClause {
    std::string region;          // structural region name (e.g. "s", "np") — empty if subtree mode
    bool is_subtree = false;     // "containing subtree [cond]" — dependency subtree containment
    ConditionPtr subtree_cond;   // condition for subtree root token
    bool negated = false;        // "not containing ..."
};

// Manatee's aligned corpora (dialect/manatee): `A within ces: B` — A inside a segment whose aligned segment in the
// corpus `ces` has a hit of B; `!within`: not inside one (executor_aligned.cpp). In pando's single index the
// aligned segments are an `s_tuid` class and `ces` a value of a document attribute (`text_iso="ces"`).
struct TokenQuery;
/// A second `within …` clause and later ones: each restricts the hits as well (`within s_tuid having [A] within
/// s_tuid having [B]`: aligned with an A and with a B). Applied before execution as position restrictions
/// (QueryExecutor::rewrite_more_withins).
struct WithinClause {
    std::string  within;
    bool         not_within = false;
    ConditionPtr having;
};

struct AlignedPart {
    std::string corpus;                  // as written: resolved against the document attributes
    bool negated = false;                // !within
    std::shared_ptr<TokenQuery> query;   // B
};

// ── The full token query ────────────────────────────────────────────────

struct TokenQuery {
    /// `a:[…] with? b:[…]`: an outer join, the source hits no target is aligned with are kept (unpaired_sources)
    bool                       parallel_outer = false;
    std::vector<QueryToken>    tokens;
    std::vector<QueryRelation> relations;  // relations[i] is between tokens[i] and tokens[i+1]
    std::string                within;     // "s", "p", "text" or empty
    bool                       not_within = false;  // "not within s"
    /// Manatee's `within` (dialect/manatee): a merge of the hits (by start, then end) with the regions that, once a
    /// hit runs past its region's end, moves on to the region holding that end and skips the hits starting before
    /// it. For a variable-length pattern it drops hits that pando's `within` keeps (executor_manatee.cpp).
    bool                       manatee_within = false;
    /// Manatee's `A | B` between sequences and its repeated groups `(A B)+`, `(A B?)?`: the query is the union of
    /// these token sequences besides `tokens`, a hit being a (start, end) pair counted once however many of them
    /// find it (executor_manatee.cpp). Within, filters and names as for `tokens`.
    std::vector<std::vector<QueryToken>> union_alternatives;
    /// Manatee's `within corpus: query` clauses, applied left to right after `within` (AlignedPart)
    std::vector<AlignedPart> aligned_parts;
    ConditionPtr               within_having;  // "within s having [cond]": existential check on region
    std::vector<WithinClause>  more_withins;   // the second `within` clause and later ones (WithinClause)
    std::vector<ContainingClause>     containing_clauses;  // "containing s", "containing subtree [cond]"
    std::vector<GlobalRegionFilter>   global_region_filters;    // :: match.text_year > 2000
    std::vector<GlobalAlignmentFilter> global_alignment_filters; // :: a.tuid = b.tuid
    std::vector<GlobalFunctionFilter>  global_function_filters;   // :: distance(a,b) < 5

    // Global position ordering constraints: :: a < b
    struct PositionOrder {
        std::string name1, name2;
        CompOp op;  // LT or GT; NEQ: two different tokens
        // `:: a >:head b`, `:: a !>:head:nsubj b`, `:: a <<:deps b`: a relation between two named tokens (the layer
        // is required here, as `:: a < b` is a position order); checked per hit
        bool is_relation = false;
        QueryRelation relation{};
    };
    std::vector<PositionOrder> position_orders;
};

// ── Display / grouping commands ─────────────────────────────────────────

enum class CommandType {
    CONCORDANCE,   // default: show matches
    COUNT,
    GROUP,
    SORT,
    FREQ,
    COLL,
    DCOLL,
    CAT,
    SIZE,
    ARF,           // arf [Name] — Manatee's average reduced frequency of the hits (KonText shows it)
    RAW,
    SHOW_ATTRS,
    SHOW_REGIONS,
    SHOW_NAMED,
    SHOW_INFO,
    SHOW_VALUES,   // show values <attr> — unique values + counts
    TABULATE,
    DESCRIBE,      // describe [offset limit] [QueryName] — materialize all attrs for matches
    STATS,         // stats avg(expr), median(expr) [by field[, ...]]
    KEYNESS,       // keyness by <attr> — subcorpus keyword extraction (#40)
    SET,           // set <name> <value> — change runtime option (#41)
    SHOW_SETTINGS, // show settings — display all runtime options (#41)
    DROP,          // drop <name> or drop all
    FILTER,        // filter [M] [not] by F [on a..b] [rank N] [excluding match] — in place (KonText p/n filter)
    SHUFFLE,       // shuffle [M] [seed N] — in place
    SAMPLE,        // sample [M] N [seed S] — in place: N random hits, in M's order
};

struct GroupCommand {
    struct StatMetric {
        enum class Kind { AVG, MEDIAN } kind = Kind::AVG;
        std::string expr;  // numeric expression, e.g. strlen(form)
    };

    CommandType type;
    std::string query_name;          // which named query to operate on
    std::vector<std::string> query_names; // multiple named queries for comparison (freq Q1, Q2 by attr)
    std::vector<std::string> fields; // fields to group/sort/coll by
    std::vector<StatMetric> stats_metrics; // stats metric expressions

    // dcoll-specific: unified relation list
    // Special names: "head" (go up), "descendants" (full subtree)
    // Any other name is a deprel filter on children (e.g. "amod", "nsubj")
    // Empty = all children (default)
    std::vector<std::string> relations;

    // dcoll anchor: named token to start from (empty = first_pos)
    std::string dcoll_anchor;
    // dcoll `(via L)`: the relatives over the relation layer L (`eff`, `deps`) instead of the basic tree
    std::string dcoll_layer;

    // coll: optional named token to centre the left/right window on (empty = span envelope)
    std::string coll_on_label;

    // keyness: optional reference query name for "keyness M vs N by attr"
    // When empty, reference = rest of corpus (default).
    std::string ref_query_name;

    // freq only: "freq Q1, Q2 by …" — compare grouped frequencies across named queries.
    // When empty, freq uses the last result (or query_name is ignored for freq; use this list).
    std::vector<std::string> freq_query_names;

    // set: setting name and value for "set <name> <value>"
    std::string set_name;
    std::string set_value;

    // tabulate: CWB-style optional window [offset limit] before fields (default limit 1000)
    size_t tabulate_offset = 0;
    size_t tabulate_limit = 1000;

    // cat: CQP-style window `cat [A] from [to]`: hit numbers from 0, `to` included
    // (SIZE_MAX: not given; then the page is the options' offset / limit)
    size_t cat_from = SIZE_MAX;
    size_t cat_to = SIZE_MAX;

    // filter M [not] by F on <from>..<to> [rank N] [excluding match] (Manatee's positive /
    // negative filter): the window's anchors as sort's `on` writes them (`match[-5]`)
    std::string filter_query;            // F
    bool filter_negative = false;        // `not by`
    std::string filter_from = "match", filter_to = "matchend";
    int filter_rank = 1;                 // >= 1 / <= -1: at least |N| matches of F; 0: one spanning the window
    bool filter_excluding_match = false; // matches of F overlapping the hit do not count

    // shuffle / sample: the random seed (`seed N`; none: one chosen when the step runs)
    bool has_seed = false;
    uint64_t seed = 0;
    size_t sample_n = 0;                 // sample: hits kept
};

/// dcoll over the basic dependency tree (no `(via L)`, or `(via head)`): needs the dependency index
inline bool dcoll_uses_basic_tree(const GroupCommand& c) { return c.dcoll_layer.empty() || c.dcoll_layer == "head"; }

/// `cat`'s page: its window (`cat A 10 19` = 10 hits from hit 10; `cat A 10` = a page from hit 10)
/// over the options' offset / limit.
inline void apply_cat_window(const GroupCommand& c, size_t& offset, size_t& limit) {
    if (c.cat_from == SIZE_MAX) return;
    offset = c.cat_from;
    if (c.cat_to != SIZE_MAX) limit = c.cat_to - c.cat_from + 1;
}

// ── Top-level statement ─────────────────────────────────────────────────

struct Statement {
    std::string name;                // if named query ("Nouns = ...")
    TokenQuery  query;               // the token query
    bool        has_query = false;

    // #16: Source | Target parallel query (when true, query is source, target_query is target)
    bool        is_parallel = false;
    TokenQuery  target_query;        // target side when is_parallel

    GroupCommand command;
    bool         has_command = false;

    /// P6.4: the statement's text as written (for a named query the part after
    /// `name =`), trimmed: with the parser options it determines the statement
    /// (result cache keys).
    std::string source;
};

using Program = std::vector<Statement>;

} // namespace pando
