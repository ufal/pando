// Full-program session API: run_program_json()
// Runs a complete CQL program (queries + commands) and returns JSON output.
// Lives in the pando_api library so both pando CLI and pando-server can use it.

#include "core/dates.h"
#include "query/dialect/dialect.h"
#include "query/date_notes.h"
#include "api/query_json.h"
#include "query/keyness_select.h"
#include "api/coll_counts.h"
#include "api/group_counts.h"
#include "api/hit_steps.h"
#include "query/sort_field.h"
#include "api/result_cache.h"
#include "api/program_subcorpora.h"
#include "api/subcorpus_stats.h"
#include "core/json_utils.h"
#include "query/parser.h"
#include "query/executor.h"
#include "index/positional_attr.h"
#include "index/dependency_index.h"

#include <iostream>
#include <sstream>
#include <chrono>
#include <algorithm>
#include <cctype>
#include <cstring>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <set>
#include <cmath>
#include <iomanip>
#include <numeric>
#include <stdexcept>

namespace pando {

// ── Session impl: hit sets (P6.1) ───────────────────────────────────────

namespace {

using SessionClock = std::chrono::steady_clock;

// Hits without per-hit extras, flat: hit i is pos[i*stride, +stride) (and ends).
struct CompactHits {
    size_t n = 0;
    size_t stride = 0;
    bool has_ends = false;
    /// every span is one token (span_ends == positions, as the executor builds
    /// them): `ends` is not stored
    bool ends_same = false;
    std::vector<CorpusPos> pos, ends;

    static bool fits(const std::vector<Match>& v, size_t& stride, bool& has_ends) {
        stride = v.empty() ? 0 : v[0].positions.size();
        has_ends = !v.empty() && !v[0].span_ends.empty();
        for (const Match& m : v) {
            if (m.positions.size() != stride) return false;
            if (has_ends ? m.span_ends.size() != stride : !m.span_ends.empty()) return false;
            if (!m.named_regions.empty() || !m.named_dep_subtrees.empty() || !m.token_group_props.empty()
                || m.token_group_match)
                return false;
        }
        return true;
    }
    static std::optional<CompactHits> from(const std::vector<Match>& v) {
        CompactHits c;
        if (!fits(v, c.stride, c.has_ends)) return std::nullopt;
        c.n = v.size();
        if (c.has_ends) {
            c.ends_same = true;
            for (const Match& m : v)
                if (!(m.positions == m.span_ends)) { c.ends_same = false; break; }
            if (c.ends_same) c.has_ends = false;
        }
        c.pos.reserve(c.n * c.stride);
        if (c.has_ends) c.ends.reserve(c.n * c.stride);
        for (const Match& m : v) {
            c.pos.insert(c.pos.end(), m.positions.begin(), m.positions.end());
            if (c.has_ends) c.ends.insert(c.ends.end(), m.span_ends.begin(), m.span_ends.end());
        }
        return c;
    }
    void fill(size_t i, Match& m) const {
        const auto b = pos.begin() + static_cast<std::ptrdiff_t>(i * stride);
        m.positions.assign(b, b + static_cast<std::ptrdiff_t>(stride));
        if (has_ends) {
            const auto e = ends.begin() + static_cast<std::ptrdiff_t>(i * stride);
            m.span_ends.assign(e, e + static_cast<std::ptrdiff_t>(stride));
        } else if (ends_same) {
            m.span_ends = m.positions;
        } else {
            m.span_ends.clear();
        }
    }
    std::vector<Match> expand(size_t from, size_t to) const {
        std::vector<Match> out(to > from ? to - from : 0);
        for (size_t i = from; i < to; ++i) fill(i, out[i - from]);
        return out;
    }
    void permute(const std::vector<size_t>& idx) {
        std::vector<CorpusPos> p2, e2;
        p2.reserve(pos.size());
        if (has_ends) e2.reserve(ends.size());
        for (size_t i : idx) {
            p2.insert(p2.end(), pos.begin() + static_cast<std::ptrdiff_t>(i * stride),
                      pos.begin() + static_cast<std::ptrdiff_t>((i + 1) * stride));
            if (has_ends)
                e2.insert(e2.end(), ends.begin() + static_cast<std::ptrdiff_t>(i * stride),
                          ends.begin() + static_cast<std::ptrdiff_t>((i + 1) * stride));
        }
        pos = std::move(p2);
        ends = std::move(e2);
    }
    size_t bytes() const { return sizeof(*this) + (pos.capacity() + ends.capacity()) * sizeof(CorpusPos); }
};

size_t match_heap_bytes(const Match& m) {
    size_t x = m.positions.heap_bytes() + m.span_ends.heap_bytes();
    x += m.named_regions.size() * 96;
    for (const auto& kv : m.named_dep_subtrees) x += 96 + kv.second.capacity() * sizeof(CorpusPos);
    x += m.token_group_props.capacity() * sizeof(std::pair<std::string, std::string>);
    return x;
}

size_t estimate_bytes(const MatchSet& ms) {
    size_t b = sizeof(MatchSet) + ms.matches.capacity() * sizeof(Match)
             + ms.parallel_matches.capacity() * sizeof(std::pair<Match, Match>);
    for (const auto& m : ms.matches) b += match_heap_bytes(m);
    for (const auto& pm : ms.parallel_matches) b += match_heap_bytes(pm.first) + match_heap_bytes(pm.second);
    return b;
}

// Bytes `n` hits of a `tokens`-token query take as Match objects (+ malloc overhead).
size_t transient_bytes(size_t n, size_t tokens) {
    // positions inline up to PosVec's capacity, else two heap arrays
    const size_t heap = tokens > PosVec::kInline ? 2 * (tokens * sizeof(CorpusPos) + 32) : 0;
    return n * (sizeof(Match) + heap);
}

/// Hits straight into CompactHits' arrays (QueryExecutor::set_hit_sink): a set
/// kept without a Match per hit. `ends` only once a span is longer than a token.
struct CompactSink : HitSink {
    size_t stride = 0, n = 0;   // stride: the query's tokens, from the first hit
    bool ends_same = true, bad = false;
    std::vector<CorpusPos> pos, ends;
    void hit(const CorpusPos* s, const CorpusPos* e, size_t k) override {
        if (n == 0) stride = k;
        if (k != stride) { bad = true; return; }
        if (ends_same && !std::equal(s, s + k, e)) {
            ends_same = false;
            ends = pos;   // the spans so far were single tokens
        }
        pos.insert(pos.end(), s, s + k);
        if (!ends_same) ends.insert(ends.end(), e, e + k);
        ++n;
    }
    CompactHits take() {
        CompactHits c;
        c.n = n;
        c.stride = stride;
        c.has_ends = !ends_same;
        c.ends_same = ends_same;
        pos.shrink_to_fit();
        ends.shrink_to_fit();
        c.pos = std::move(pos);
        c.ends = std::move(ends);
        return c;
    }
};

// An in-place step on a set's hits, kept so that the hits can be built again (after
// drop_caches): sort, filter (with its filter query's spans), shuffle, sample (with their seeds).
struct HitStep {
    CommandType kind = CommandType::SORT;
    std::vector<std::string> fields;              // sort
    GroupCommand filter;                          // filter: window, rank, not, excluding
    std::shared_ptr<const FilterSpans> spans;     // filter: F's hits
    uint64_t seed = 0;                            // shuffle / sample
    size_t n = 0;                                 // sample
};

// One stored result: the recipe (query AST + its steps) and, once a command
// needed every hit, the materialised hits (compact when they are plain).
struct HitSet {
    std::shared_ptr<Program> prog;   // keeps the AST alive (compile state is corpus-bound)
    size_t stmt = 0;                 // the query statement in *prog
    std::string text;                // the /query text (empty for /run statements)
    std::string display;             // shown in results / info
    bool allow_empty_alignment = false;
    std::vector<std::vector<std::string>> sorts;
    /// every in-place step in order (the sorts too); replayed when the hits are built again
    std::vector<HitStep> steps;
    /// a filter or sample step: the hits are not the query's (counts, collocations and
    /// pages need the kept hits, and no cached command result applies)
    bool hits_changed() const {
        for (const auto& st : steps)
            if (st.kind == CommandType::FILTER || st.kind == CommandType::SAMPLE) return true;
        return false;
    }
    bool only_sorted() const {
        for (const auto& st : steps)
            if (st.kind != CommandType::SORT) return false;
        return true;
    }
    /// P7.10: a single sort step done without the hits (keys counted, pages re-run)
    std::shared_ptr<const SortIndex> sort_index;
    /// P6.4: what determines the hits (parser options + the query statement's text),
    /// for result cache keys; empty when the query depends on the session (labels
    /// of earlier statements, `where` sets, dep_subtree sources): not cached.
    std::string recipe;
    /// EF-12: the subcorpus the hits were restricted to, and the statistics it implies
    SubcorpusStatsPtr sc_stats;
    NameIndexMap nm, tnm;
    bool total_known = false;
    size_t total = 0;
    bool total_exact = false;
    bool materialised = false;
    std::optional<CompactHits> compact;   // the hits, when plain …
    MatchSet ms;                          // … otherwise here (parallel: parallel_matches)
    size_t bytes = 0;
    SessionClock::time_point last_used = SessionClock::now();

    const Statement& st() const { return (*prog)[stmt]; }
    bool parallel() const { return st().is_parallel; }
    size_t hit_count() const {
        if (compact) return compact->n;
        return parallel() ? ms.parallel_matches.size() : ms.matches.size();
    }
    void touch() { last_used = SessionClock::now(); }
    void know_total(size_t n, bool exact) {
        if (total_known && total_exact && !exact) return;   // an exact total wins
        total_known = true;
        total = n;
        total_exact = exact;
    }
    // Keep every hit (`all` holds all of them, in the set's order).
    void keep(MatchSet&& all) {
        const size_t n = parallel() ? all.parallel_matches.size() : all.matches.size();
        know_total(n, true);
        compact.reset();
        if (!parallel()) compact = CompactHits::from(all.matches);
        if (compact) {
            ms = MatchSet{};
            ms.plan_path = all.plan_path;
            bytes = compact->bytes();
        } else {
            all.total_count = n;
            all.total_exact = true;
            all.aggregate_buckets.reset();
            ms = std::move(all);
            bytes = estimate_bytes(ms);
        }
        materialised = true;
    }
    // Keep hits built straight into compact arrays (CompactSink), in the set's order.
    void keep_compact(CompactHits&& c, std::string plan_path) {
        know_total(c.n, true);
        compact = std::move(c);
        ms = MatchSet{};
        ms.plan_path = std::move(plan_path);
        bytes = compact->bytes();
        materialised = true;
    }
    void drop() {
        compact.reset();
        ms = MatchSet{};
        materialised = false;
        bytes = 0;
    }
    // Every hit as a MatchSet (compact sets are expanded into `tmp`).
    const MatchSet& full_view(std::optional<MatchSet>& tmp) const {
        if (!compact) return ms;
        tmp.emplace();
        tmp->matches = compact->expand(0, compact->n);
        tmp->total_count = compact->n;
        tmp->total_exact = true;
        tmp->plan_path = ms.plan_path;
        return *tmp;
    }
    // `sort … by fields` on the kept hits (stable; bytewise per field, as the CLI, CQP and
    // Manatee sort: the order sort_matches_by_key gives with group_key_order = false).
    void sort_by(const Corpus& corpus, const std::vector<std::string>& fields) {
        if (!compact) {
            sort_matches_by_key(corpus, ms.matches, nm, fields, /*group_key_order=*/false);
            return;
        }
        std::vector<std::string> keys(compact->n);
        Match m;
        for (size_t i = 0; i < compact->n; ++i) {
            compact->fill(i, m);
            keys[i] = make_group_key(corpus, m, nm, fields);
        }
        std::vector<size_t> idx(compact->n);
        std::iota(idx.begin(), idx.end(), size_t{0});
        std::stable_sort(idx.begin(), idx.end(), [&](size_t a, size_t b) { return keys[a] < keys[b]; });
        compact->permute(idx);
        bytes = compact->bytes();
    }
    // Keep the hits at `idx`, in that order (a subset or a permutation).
    void reorder(const std::vector<size_t>& idx) {
        if (compact) {
            compact->permute(idx);
            compact->n = idx.size();
            bytes = compact->bytes();
        } else {
            std::vector<Match> v;
            v.reserve(idx.size());
            for (size_t i : idx) v.push_back(std::move(ms.matches[i]));
            ms.matches = std::move(v);
            ms.total_count = ms.matches.size();
            bytes = estimate_bytes(ms);
        }
        total_known = true;
        total = idx.size();
        total_exact = true;
    }
    // One step on the kept hits (plain, not aligned: the commands check).
    void apply(const Corpus& corpus, const HitStep& st) {
        const size_t n = hit_count();
        switch (st.kind) {
            case CommandType::SORT:
                sort_by(corpus, st.fields);
                return;
            case CommandType::FILTER: {
                std::vector<size_t> keep;
                Match m;
                for (size_t i = 0; i < n; ++i) {
                    const Match* h = &m;
                    if (compact) compact->fill(i, m);
                    else h = &ms.matches[i];
                    if (filter_window_has(*h, nm, st.filter, *st.spans) != st.filter.filter_negative)
                        keep.push_back(i);
                }
                reorder(keep);
                return;
            }
            case CommandType::SHUFFLE:
                reorder(shuffled_order(n, st.seed));
                return;
            case CommandType::SAMPLE:
                reorder(sample_indices(n, st.n, st.seed));
                return;
            default:
                return;
        }
    }
    // /query JSON for a page of the kept hits.
    std::string page(const Corpus& corpus, const QueryOptions& opts, std::string_view extra) {
        if (!compact) {
            ms.total_count = hit_count();
            ms.total_exact = true;
            return to_query_result_json(corpus, display, ms, opts, 0.0, extra);
        }
        const size_t from = std::min(opts.offset, compact->n);
        const size_t to = std::min(compact->n, from + opts.limit);
        MatchSet pm;
        pm.matches = compact->expand(from, to);
        pm.total_count = compact->n;
        pm.total_exact = true;
        pm.plan_path = ms.plan_path;
        return to_query_result_json(corpus, display, pm, opts, 0.0, extra, from);
    }
};
using HitSetPtr = std::shared_ptr<HitSet>;

}  // namespace

HitSetTooLarge::HitSetTooLarge(const std::string& name, size_t h, size_t lim, std::string which,
                               bool lower_bound)
    : std::runtime_error(which == "max_count_hits"
          ? "query " + name + " has " + (lower_bound ? "more than " + std::to_string(lim)
                                                     : std::to_string(h))
                + " hits; counting, sorting and collocations are limited to "
                + std::to_string(lim) + " hits"
          : "hit set " + name + " has " + std::to_string(h)
                + " hits, more than this session materialises (" + std::to_string(lim) + ")"),
      hits(h), limit(lim), limit_name(std::move(which)), at_least(lower_bound) {}

struct ProgramSession::Impl {
    std::map<std::string, HitSetPtr> sets;   // "Last" and the named sets
    ResultCache* cache = nullptr;            // P6.4 (shared by the server's sessions)
    size_t max_hits = 0;                     // 0 = no limit
    ProgramSession::AdmitFn admit;
    SessionSubcorpora subcorpora;            // EF-12: `S = (…) & (…)`, `use S`

    HitSetPtr find(const std::string& name) const {
        auto it = sets.find(name);
        return it == sets.end() ? nullptr : it->second;
    }
    /// Persistent names: token / region label → the latest query that bound it: its
    /// set while the session still holds it (hits kept there are reused), else the
    /// recipe, re-run when a later statement aligns with the label.
    struct LabelRef {
        std::weak_ptr<HitSet> live;
        HitSetPtr recipe;   // prog + stmt + name map, never holds hits
    };
    std::map<std::string, LabelRef> labels;

    void bind(const std::string& name, const HitSetPtr& hs) {
        sets["Last"] = hs;
        if (!name.empty() && name != "Last") sets[name] = hs;
        const Statement& st = hs->st();
        if (!st.is_parallel && !(st.query.tokens.size() == 1 && st.query.tokens[0].is_dep_subtree))
            if (auto labs = QueryExecutor::query_labels(st.query); !labs.empty()) {
                auto recipe = std::make_shared<HitSet>();
                recipe->prog = hs->prog;
                recipe->stmt = hs->stmt;
                recipe->display = hs->display;
                recipe->allow_empty_alignment = hs->allow_empty_alignment;
                recipe->nm = hs->nm;
                for (const auto& label : labs) labels[label] = LabelRef{hs, recipe};
            }
    }
    HitSetInfo describe(const std::string& name, const HitSetPtr& hs) const {
        HitSetInfo i;
        i.name = name;
        i.query = hs->display;
        i.parallel = hs->parallel();
        i.materialised = hs->materialised;
        i.hits = hs->materialised ? hs->hit_count() : 0;
        i.total_known = hs->total_known;
        i.total = hs->total;
        i.total_exact = hs->total_exact;
        i.bytes = hs->materialised ? hs->bytes : 0;
        i.sorts = hs->sorts;
        for (const auto& [n, other] : sets)
            if (other == hs && n != name) i.aliases.push_back(n);
        i.idle_s = std::chrono::duration<double>(SessionClock::now() - hs->last_used).count();
        return i;
    }
};

ProgramSession::ProgramSession() : impl_(std::make_unique<Impl>()) {}
ProgramSession::~ProgramSession() = default;
ProgramSession::ProgramSession(ProgramSession&&) noexcept = default;
ProgramSession& ProgramSession::operator=(ProgramSession&&) noexcept = default;

namespace {

void setup_executor(QueryExecutor& ex, const HitSet& hs, ExecProgress* progress) {
    ex.set_include_empty_alignment_values(hs.allow_empty_alignment);
    if (progress) ex.set_progress(progress);
}

// The exact total of a set (counted once, then known).
size_t set_total_count(const Corpus& corpus, HitSet& hs, unsigned threads, ExecProgress* progress) {
    hs.touch();
    if (hs.total_known && hs.total_exact) return hs.total;
    if (hs.materialised) { hs.know_total(hs.hit_count(), true); return hs.total; }
    QueryExecutor ex(corpus);
    setup_executor(ex, hs, progress);
    const Statement& st = hs.st();
    MatchSet ms = st.is_parallel ? ex.execute_parallel(st.query, st.target_query, 1, true)
                                 : ex.execute(st.query, 1, true, 0, 0, 0, std::max(1u, threads));
    hs.know_total(ms.total_count, ms.total_exact);
    return hs.total;
}

// ProgramOptions::max_count_hits: refuse a set with more hits, counting at most
// limit + 1 of them (a capped count stops early on the paths that count one by one).
void check_count_limit(const Corpus& corpus, HitSet& hs, const std::string& name, size_t limit,
                       unsigned threads, ExecProgress* progress) {
    if (limit == 0) return;
    if (hs.materialised) hs.know_total(hs.hit_count(), true);
    if (hs.total_known && hs.total_exact) {
        if (hs.total > limit) throw HitSetTooLarge(name, hs.total, limit, "max_count_hits");
        return;
    }
    QueryExecutor ex(corpus);
    setup_executor(ex, hs, progress);
    const Statement& st = hs.st();
    MatchSet ms = st.is_parallel ? ex.execute_parallel(st.query, st.target_query, 1, true)
                                 : ex.execute(st.query, 1, true, limit + 1, 0, 0, std::max(1u, threads));
    if (ms.total_exact) hs.know_total(ms.total_count, true);
    if (ms.total_count > limit)
        throw HitSetTooLarge(name, ms.total_count, limit, "max_count_hits", !ms.total_exact);
}

// Every hit of `hs` in memory (the query again, then its sort steps). The total
// is counted first when unknown, so the size limit and the admission (the Match
// objects exist until they are compacted) are decided before anything is built.
void materialise(const Corpus& corpus, HitSet& hs, const std::string& name, const ProgramSession::Impl& S,
                 unsigned threads, ExecProgress* progress) {
    hs.touch();
    if (hs.materialised) return;
    const size_t total = set_total_count(corpus, hs, threads, progress);
    if (S.max_hits && total > S.max_hits) throw HitSetTooLarge(name, total, S.max_hits);
    std::shared_ptr<void> token;
    const Statement& st = hs.st();
    if (S.admit) {
        const size_t toks = std::max<size_t>(1, st.query.tokens.size() + (st.is_parallel ? st.target_query.tokens.size() : 0));
        token = S.admit(transient_bytes(total, toks), progress);
    }
    QueryExecutor ex(corpus);
    setup_executor(ex, hs, progress);
    // hits with nothing to check after the kernels go straight into the compact
    // arrays: ~8 bytes per token instead of a Match each (~100 bytes + growth)
    if (!st.is_parallel && ex.may_sink_hits(st.query)) {
        CompactSink sink;
        ex.set_hit_sink(&sink);
        MatchSet ms = ex.execute(st.query, 0, true, 0, 0, 0, 1);
        const size_t sunk = ex.sink_hits();
        ex.set_hit_sink(nullptr);
        if (sunk == 0) {
            // a path that returns its hits itself (no per-hit loop): as before
            hs.keep(std::move(ms));
            for (const auto& step : hs.steps) hs.apply(corpus, step);
            return;
        }
        if (!sink.bad && ms.matches.empty() && ms.total_exact && sink.n == ms.total_count) {
            hs.keep_compact(sink.take(), ms.plan_path);
            for (const auto& step : hs.steps) hs.apply(corpus, step);
            return;
        }
        // mixed (should not happen): the plain run below
    }
    MatchSet ms = st.is_parallel
        ? ex.execute_parallel(st.query, st.target_query, 0, false)
        : ex.execute(st.query, 0, true, 0, 0, 0, std::max(1u, threads));
    hs.keep(std::move(ms));
    for (const auto& step : hs.steps) hs.apply(corpus, step);
}

// `count / freq … by fields` over a set without its hits: the aggregation sink.
MatchSet aggregate(const Corpus& corpus, HitSet& hs, const std::vector<std::string>& fields,
                   unsigned threads, ExecProgress* progress) {
    hs.touch();
    QueryExecutor ex(corpus);
    setup_executor(ex, hs, progress);
    MatchSet ms = ex.execute(hs.st().query, 0, true, 0, 0, 0, std::max(1u, threads), &fields);
    if (ms.aggregate_buckets) hs.know_total(ms.aggregate_buckets->total_hits, true);
    else if (ms.total_exact) hs.know_total(ms.total_count, true);
    return ms;
}

// P6.4: the recipe of a statement (see HitSet::recipe); "" = depends on the session.
std::string recipe_of(const Statement& st, bool strict, bool allow_empty_alignment, bool external = false) {
    if (st.source.empty() || external) return {};
    auto session_bound = [](const TokenQuery& q) {
        if (!q.global_alignment_filters.empty()) return true;
        for (const auto& t : q.tokens)
            if (t.is_dep_subtree || !t.where_refs.empty()) return true;
        return false;
    };
    if (session_bound(st.query) || (st.is_parallel && session_bound(st.target_query))) return {};
    return cache_key({"recipe/1", strict ? "strict" : "-", allow_empty_alignment ? "empty" : "-", st.source});
}

std::string sorts_key(const std::vector<std::vector<std::string>>& sorts) {
    std::string k;
    for (const auto& step : sorts) {
        for (const auto& f : step) { k += f; k += ','; }
        k += ';';
    }
    return k;
}

// P7.10: `sort set by fields` without materialising: the hits per sort key (pass 1);
// false = sort the kept hits (set already kept, parallel, sorted before, or keys
// the index does not cover).
bool sort_lazily(const Corpus& corpus, HitSet& hs, const std::vector<std::string>& fields,
                 ExecProgress* progress, ResultCache* cache) {
    if (hs.materialised || hs.parallel() || !hs.steps.empty() || fields.empty()) return false;
    std::string ck;
    std::shared_ptr<const SortIndex> idx;
    if (cache && !hs.recipe.empty()) {
        ck = cache_key({"sortindex/2", hs.recipe, sorts_key({fields})});
        if (auto e = cache->get(ck)) idx = e->sort;
    }
    if (!idx) {
        QueryExecutor ex(corpus);
        setup_executor(ex, hs, progress);
        const NameIndexMap& nm = hs.nm;
        auto key = [&](const Match& m) { return make_group_key(corpus, m, nm, fields); };
        auto less = [](const std::string& a, const std::string& b) { return a < b; };   // bytewise (CLI, CQP, Manatee)
        idx = ex.build_sort_index(hs.st().query, fields, key, less);
        if (idx && !ck.empty()) {
            ResultCache::Entry e;
            e.sort = idx;
            cache->put(ck, std::move(e));
        }
    }
    if (!idx) return false;
    hs.know_total(idx->total, true);
    hs.sort_index = std::move(idx);
    hs.sorts.push_back(fields);
    HitStep step;
    step.fields = fields;
    hs.steps.push_back(std::move(step));
    return true;
}

// The hits at sorted positions [from, to) of a lazily sorted set (pass 2).
std::optional<MatchSet> sorted_page_of(const Corpus& corpus, HitSet& hs, size_t from, size_t to,
                                       ExecProgress* progress, ResultCache* cache) {
    if (!hs.sort_index || hs.materialised || hs.sorts.size() != 1) return std::nullopt;
    to = std::min(to, hs.sort_index->total);
    from = std::min(from, to);
    if (!cache || hs.recipe.empty()) {
        QueryExecutor ex(corpus);
        setup_executor(ex, hs, progress);
        return ex.sorted_page(hs.st().query, *hs.sort_index, from, to);
    }
    // a run fetches the aligned block(s) of kBlock sorted positions around the page
    // and caches them: paging on (KonText) is then served from the cache
    constexpr size_t kBlock = 1024;
    const size_t bfrom = from / kBlock * kBlock;
    const size_t bto = std::min(hs.sort_index->total, (to + kBlock - 1) / kBlock * kBlock);
    const std::string ck = cache_key({"sortblock/2", hs.recipe, sorts_key(hs.sorts), std::to_string(bfrom),
                                      std::to_string(bto)});
    std::shared_ptr<const MatchSet> block;
    if (auto e = cache->get(ck); e && e->page) block = e->page;
    if (!block) {
        QueryExecutor ex(corpus);
        setup_executor(ex, hs, progress);
        auto got = ex.sorted_page(hs.st().query, *hs.sort_index, bfrom, bto);
        if (!got) return std::nullopt;
        block = std::make_shared<const MatchSet>(std::move(*got));
        ResultCache::Entry e;
        e.page = block;
        cache->put(ck, std::move(e));
    }
    MatchSet page;
    page.total_count = block->total_count;
    page.total_exact = block->total_exact;
    page.plan_path = block->plan_path;
    page.num_tokens = block->num_tokens;
    const size_t a = std::min(from - bfrom, block->matches.size());
    const size_t b = std::min(to - bfrom, block->matches.size());
    page.matches.assign(block->matches.begin() + static_cast<std::ptrdiff_t>(a),
                        block->matches.begin() + static_cast<std::ptrdiff_t>(b));
    return page;
}

// P6.4: a page of a set's query (`max_m` hits, total counted when `count`), cached.
MatchSet query_page_of(const Corpus& corpus, QueryExecutor& ex, const HitSet& hs, size_t max_m, bool count,
                       size_t cap, unsigned threads, ResultCache* cache) {
    std::string ck;
    if (cache && !hs.recipe.empty()) {
        ck = cache_key({"page", hs.recipe, std::to_string(max_m), count ? "count" : "-", std::to_string(cap)});
        if (auto e = cache->get(ck); e && e->page) return *e->page;
    }
    (void)corpus;
    MatchSet ms = ex.execute(hs.st().query, max_m, count, cap, 0, 0, threads);
    if (!ck.empty()) {
        ResultCache::Entry e;
        e.page = std::make_shared<const MatchSet>(ms);
        cache->put(ck, std::move(e));
    }
    return ms;
}

}  // namespace

// ── ProgramSession: hit-set API ─────────────────────────────────────────

void ProgramSession::store_query(const Corpus& corpus, const std::string& name, const std::string& query_text,
                                 const QueryOptions& opts, const MatchSet& result) {
    auto prog = std::make_shared<Program>(parse_query_program(corpus, query_text, opts));   // with its subcorpus
    size_t si = 0;
    while (si < prog->size() && !(*prog)[si].has_query) ++si;
    if (si == prog->size()) throw std::runtime_error("not a query: " + query_text);
    auto hs = std::make_shared<HitSet>();
    hs->prog = prog;
    hs->stmt = si;
    hs->text = query_text;
    hs->display = query_text;
    hs->allow_empty_alignment = opts.allow_empty_alignment;
    const Statement& st = hs->st();
    hs->recipe = recipe_of(st, opts.strict_quoted_strings, opts.allow_empty_alignment);
    if (!opts.default_attr.empty() && !hs->recipe.empty()) hs->recipe += "\x1f" "default_attr=" + opts.default_attr;
    if (std::string sk = subcorpus_cache_key(opts); !sk.empty() && !hs->recipe.empty())
        hs->recipe += "\x1fsubcorpus=" + sk;
    if (opts.subcorpus && opts.subcorpus->sc) {
        auto st_sc = std::make_shared<SubcorpusStats>();
        st_sc->use = opts.subcorpus->is_use() ? opts.subcorpus : nullptr;
        st_sc->inside = opts.subcorpus->sc;
        st_sc->reported = opts.subcorpus;
        hs->sc_stats = st_sc;
    }
    hs->nm = st.is_parallel ? build_name_map(st.query) : QueryExecutor::build_name_map_for_stripped_query(st.query);
    hs->tnm = st.is_parallel ? build_name_map(st.target_query) : NameIndexMap{};
    if (opts.total && result.total_exact) {
        hs->know_total(result.total_count, true);
        // the page held every hit (run_single_query pages from 0): keep them
        if (!st.is_parallel && result.matches.size() == result.total_count && !result.aggregate_buckets) {
            MatchSet all = result;
            hs->keep(std::move(all));
        }
    }
    impl_->bind(name, hs);
}

bool ProgramSession::has(const std::string& name) const { return impl_->find(name) != nullptr; }

std::optional<HitSetInfo> ProgramSession::info(const std::string& name) const {
    auto hs = impl_->find(name);
    if (!hs) return std::nullopt;
    return impl_->describe(name, hs);
}

std::vector<HitSetInfo> ProgramSession::list() const {
    std::vector<HitSetInfo> out;
    for (const auto& [n, hs] : impl_->sets) out.push_back(impl_->describe(n, hs));
    return out;
}

std::string ProgramSession::query_text(const std::string& name) const {
    auto hs = impl_->find(name);
    return hs ? hs->text : std::string();
}

void ProgramSession::set_total(const std::string& name, size_t total, bool exact) {
    if (auto hs = impl_->find(name)) hs->know_total(total, exact);
}

std::string ProgramSession::page_json(const Corpus& corpus, const std::string& name, const QueryOptions& opts,
                                      ExecProgress* progress, std::string_view extra_result_fields,
                                      std::optional<std::pair<size_t, bool>> shown_total) {
    auto hs = impl_->find(name);
    if (!hs) throw UnknownHitSet(name);
    hs->touch();
    const unsigned threads = std::max(1u, opts.threads);
    if (!hs->materialised && hs->sort_index && opts.limit > 0) {
        auto t0 = std::chrono::high_resolution_clock::now();
        const size_t to = opts.limit > SIZE_MAX - opts.offset ? SIZE_MAX : opts.offset + opts.limit;
        if (auto page = sorted_page_of(corpus, *hs, opts.offset, to, progress, impl_->cache)) {
            const double elapsed = std::chrono::duration<double, std::milli>(
                                       std::chrono::high_resolution_clock::now() - t0).count();
            return to_query_result_json(corpus, hs->display, *page, opts, elapsed, extra_result_fields,
                                        std::min(opts.offset, page->total_count));
        }
    }
    if (!hs->materialised && (!hs->steps.empty() || hs->parallel()))
        materialise(corpus, *hs, name, *impl_, threads, progress);
    // A deep page of a lazy set: materialise once (every later page is a slice)
    // instead of running the query to offset+limit again for each page.
    constexpr size_t kDeepPage = 10000;
    if (!hs->materialised && opts.offset >= kDeepPage && opts.limit > 0) {
        try {
            materialise(corpus, *hs, name, *impl_, threads, progress);
        } catch (const HitSetTooLarge&) {
            // too many to keep: page by running the query (below)
        }
    }
    if (hs->materialised) return hs->page(corpus, opts, extra_result_fields);
    if (opts.limit == 0) {   // the total only (a limit-0 run would materialise every hit)
        MatchSet ms;
        if (opts.total && !shown_total) set_total_count(corpus, *hs, threads, progress);
        if (hs->total_known) { ms.total_count = hs->total; ms.total_exact = hs->total_exact; }
        else if (shown_total) { ms.total_count = shown_total->first; ms.total_exact = shown_total->second; }
        else ms.total_exact = false;
        return to_query_result_json(corpus, hs->display, ms, opts, 0.0, extra_result_fields);
    }
    // not materialised, not sorted: the page of the query itself
    QueryExecutor ex(corpus);
    setup_executor(ex, *hs, progress);
    const bool count = opts.total && !(hs->total_known && hs->total_exact) && !shown_total;
    const size_t cap = (count && opts.max_total > 0) ? opts.max_total : 0;
    auto t0 = std::chrono::high_resolution_clock::now();
    MatchSet ms = query_page_of(corpus, ex, *hs, opts.offset + opts.limit, count, cap, threads, impl_->cache);
    const double elapsed = std::chrono::duration<double, std::milli>(
                               std::chrono::high_resolution_clock::now() - t0).count();
    if (count && ms.total_exact) hs->know_total(ms.total_count, true);
    if (hs->total_known && (opts.total || hs->total_exact)) {
        ms.total_count = hs->total;
        ms.total_exact = hs->total_exact;
    } else if (shown_total) {
        ms.total_count = std::max(shown_total->first, ms.matches.size());
        ms.total_exact = shown_total->second;
    }
    return to_query_result_json(corpus, hs->display, ms, opts, elapsed, extra_result_fields);
}

size_t ProgramSession::cache_bytes() const {
    std::set<const HitSet*> seen;
    size_t b = 0;
    for (const auto& kv : impl_->sets)
        if (kv.second->materialised && seen.insert(kv.second.get()).second) b += kv.second->bytes;
    return b;
}

size_t ProgramSession::drop_caches() {
    size_t freed = 0;
    std::set<const HitSet*> seen;
    for (auto& kv : impl_->sets) {
        HitSet& hs = *kv.second;
        if (!hs.materialised || !seen.insert(&hs).second) continue;
        freed += hs.bytes;
        hs.drop();
    }
    return freed;
}

void ProgramSession::set_result_cache(ResultCache* cache) { impl_->cache = cache; }

std::optional<std::string> ProgramSession::subcorpus_definition(const std::string& name) const {
    auto d = impl_->subcorpora.defs.find(name);
    if (d != impl_->subcorpora.defs.end()) return d->second;
    if (HitSetPtr hs = impl_->find(name)) {
        const Statement& st = hs->st();
        if (st.is_parallel || !st.has_query) return std::nullopt;
        std::string src = !hs->text.empty() ? hs->text : st.source;
        if (src.empty()) return std::nullopt;
        return src;
    }
    return std::nullopt;
}

void ProgramSession::set_max_hits(size_t n) { impl_->max_hits = n; }
void ProgramSession::set_admission(AdmitFn admit) { impl_->admit = std::move(admit); }
size_t ProgramSession::size() const { return impl_->sets.size(); }
void ProgramSession::clear() { impl_->sets.clear(); }

// ── Helpers ──────────────────────────────────────────────────────────────
// build_name_map is already inline in executor.h — just use it directly.

static std::string make_key(const Corpus& corpus, const Match& m,
                            const NameIndexMap& name_map,
                            const std::vector<std::string>& fields) {
    return make_group_key(corpus, m, name_map, fields);   // (fields with options too)
}

static std::unordered_set<LexiconId> build_stoplist_ids(const PositionalAttr& pa, size_t top_n) {
    std::unordered_set<LexiconId> out;
    if (top_n == 0) return out;
    std::vector<std::pair<LexiconId, size_t>> items;
    const auto& lex = pa.lexicon();
    items.reserve(lex.size());
    for (LexiconId id = 0; id < lex.size(); ++id) {
        size_t c = pa.count_of_id(id);
        if (c == 0) continue;
        items.push_back({id, c});
    }
    std::sort(items.begin(), items.end(), [&](const auto& a, const auto& b) {
        if (a.second != b.second) return a.second > b.second;
        return std::string(lex.get(a.first)) < std::string(lex.get(b.first));
    });
    size_t keep = std::min(top_n, items.size());
    for (size_t i = 0; i < keep; ++i) out.insert(items[i].first);
    return out;
}


struct FreqSubcorpusSpec {
    const StructuralAttr* sa = nullptr;
    struct FieldSpec {
        std::string region_attr;
        std::optional<DatePart> part;   // a date function (core/dates), or the value itself
    };
    std::vector<FieldSpec> fields;
};

static std::optional<std::string> apply_date_bucket(std::string_view raw, std::optional<DatePart> part) {
    if (!part) return std::string(raw);
    return date_part_label(raw, *part);
}

static std::optional<FreqSubcorpusSpec> resolve_freq_subcorpus_spec(
        const Corpus& corpus, const std::vector<std::string>& fields) {
    if (fields.empty()) return std::nullopt;
    auto resolve_region = [&](const std::string& attr_spec, std::optional<DatePart> part,
                              const StructuralAttr** expected_sa)
            -> std::optional<FreqSubcorpusSpec::FieldSpec> {
        RegionAttrParts parts;
        if (!split_region_attr_name(attr_spec, parts) || !corpus.has_structure(parts.struct_name))
            return std::nullopt;
        const auto& sa = corpus.structure(parts.struct_name);
        if (*expected_sa && *expected_sa != &sa) return std::nullopt;
        *expected_sa = &sa;
        auto rkey = resolve_region_attr_key(sa, parts.struct_name, parts.attr_name);
        if (!rkey) return std::nullopt;
        FreqSubcorpusSpec::FieldSpec fs;
        fs.region_attr = *rkey;
        fs.part = part;
        return fs;
    };
    auto parse_wrapped = [&](const std::string& f, const char* name)
            -> std::optional<std::string> {
        const size_t n = std::strlen(name);
        if (f.size() <= n + 2 || f.compare(0, n, name) != 0 || f[n] != '(' || f.back() != ')')
            return std::nullopt;
        std::string inner = f.substr(n + 1, f.size() - n - 2);
        if (inner.rfind("match.", 0) == 0 && inner.size() > 6)
            inner = inner.substr(6);
        return inner;
    };
    auto parse_field = [&](const std::string& f, const StructuralAttr** expected_sa)
            -> std::optional<FreqSubcorpusSpec::FieldSpec> {
        if (auto base = resolve_region(f, std::nullopt, expected_sa)) return base;
        const size_t open = f.find('(');
        if (open != std::string::npos && open > 0) {
            const std::string fname = f.substr(0, open);
            if (auto part = date_part_of_function(fname))
                if (auto inner = parse_wrapped(f, fname.c_str()))
                    return resolve_region(*inner, part, expected_sa);
        }
        return std::nullopt;
    };

    const StructuralAttr* common_sa = nullptr;
    FreqSubcorpusSpec spec;
    for (const auto& f : fields) {
        auto fs = parse_field(f, &common_sa);
        if (!fs) return std::nullopt;
        spec.fields.push_back(std::move(*fs));
    }
    spec.sa = common_sa;
    if (!spec.sa || spec.fields.empty()) return std::nullopt;
    return spec;
}

static std::unordered_map<std::string, double> build_freq_subcorpus_sizes(
        const FreqSubcorpusSpec& spec,
        const std::vector<std::string>& keys,
        double corpus_size, const SubcorpusStats* sc = nullptr) {
    std::unordered_map<std::string, double> out;
    if (!spec.sa) return out;

    // (under `use`: the part of each region inside the subcorpus, from the loop below)
    if (spec.fields.size() == 1 && !spec.fields[0].part && !(sc && sc->use)) {
        const auto& f0 = spec.fields[0];
        for (const auto& key : keys) {
            size_t span = spec.sa->token_span_sum_for_attr_eq(f0.region_attr, key);
            out[key] = (span > 0 && span != SIZE_MAX) ? static_cast<double>(span) : corpus_size;
        }
        return out;
    }

    std::unordered_map<std::string, size_t> span_by_key;
    for (size_t ri = 0; ri < spec.sa->region_count(); ++ri) {
        std::string key;
        bool ok = true;
        for (size_t i = 0; i < spec.fields.size(); ++i) {
            const auto& fs = spec.fields[i];
            auto bucket = apply_date_bucket(spec.sa->region_value(fs.region_attr, ri), fs.part);
            if (!bucket) { ok = false; break; }
            if (i) key.push_back('\t');
            key += *bucket;
        }
        if (!ok) continue;
        Region rg = spec.sa->get(ri);
        if (rg.end < rg.start) continue;
        span_by_key[key] += static_cast<size_t>(stats_span_tokens(sc, rg.start, rg.end));
    }
    for (const auto& key : keys) {
        auto it = span_by_key.find(key);
        size_t span = (it != span_by_key.end()) ? it->second : 0;
        out[key] = (span > 0 && span != SIZE_MAX) ? static_cast<double>(span) : corpus_size;
    }
    return out;
}

static bool aggregate_command_targets_stmt(const Statement& stmt, const GroupCommand& ncmd) {
    if (ncmd.query_name.empty())
        return true;
    if (!stmt.name.empty())
        return ncmd.query_name == stmt.name;
    return ncmd.query_name == "Last";
}

// ── Association measures ────────────────────────────────────────────────

struct CollEntry {
    LexiconId id;
    std::string form;
    size_t obs;
    size_t f_coll;
    size_t f_node;
    size_t N;
};

static double compute_logdice(const CollEntry& e) {
    if (e.f_node == 0 && e.f_coll == 0) return 0;
    double d = 2.0 * static_cast<double>(e.obs) / (static_cast<double>(e.f_node) + static_cast<double>(e.f_coll));
    if (d <= 0) return 0;
    return 14.0 + log2(d);
}

static double compute_mi(const CollEntry& e) {
    if (e.obs == 0 || e.f_coll == 0 || e.f_node == 0 || e.N == 0) return 0;
    double expected = static_cast<double>(e.f_node) * static_cast<double>(e.f_coll) / static_cast<double>(e.N);
    if (expected == 0) return 0;
    return log2(static_cast<double>(e.obs) / expected);
}

static double compute_mi3(const CollEntry& e) {
    if (e.obs == 0 || e.f_coll == 0 || e.f_node == 0 || e.N == 0) return 0;
    double expected = static_cast<double>(e.f_node) * static_cast<double>(e.f_coll) / static_cast<double>(e.N);
    if (expected == 0) return 0;
    return log2(static_cast<double>(e.obs) * static_cast<double>(e.obs) * static_cast<double>(e.obs) / expected);
}

static double compute_tscore(const CollEntry& e) {
    if (e.obs == 0 || e.f_coll == 0 || e.f_node == 0 || e.N == 0) return 0;
    double expected = static_cast<double>(e.f_node) * static_cast<double>(e.f_coll) / static_cast<double>(e.N);
    return (static_cast<double>(e.obs) - expected) / sqrt(static_cast<double>(e.obs));
}

static double compute_ll(const CollEntry& e) {
    double a = static_cast<double>(e.obs);
    double b = static_cast<double>(e.f_coll) - a;
    double c = static_cast<double>(e.f_node) - a;
    double d = static_cast<double>(e.N) - a - b - c;
    if (b < 0) b = 0; if (c < 0) c = 0; if (d < 0) d = 0;
    double n = static_cast<double>(e.N);
    auto xlogx = [](double x, double total) -> double {
        if (x <= 0 || total <= 0) return 0;
        return x * log(x / total);
    };
    double row1 = a + b, row2 = c + d;
    double col1 = a + c, col2 = b + d;
    return 2.0 * (xlogx(a, row1 * col1 / n) + xlogx(b, row1 * col2 / n) +
                  xlogx(c, row2 * col1 / n) + xlogx(d, row2 * col2 / n));
}

static double compute_measure(const std::string& name, const CollEntry& e) {
    if (name == "mi")       return compute_mi(e);
    if (name == "mi3")      return compute_mi3(e);
    if (name == "t" || name == "tscore") return compute_tscore(e);
    if (name == "logdice")  return compute_logdice(e);
    if (name == "ll")       return compute_ll(e);
    if (name == "dice") {
        if (e.f_node == 0 && e.f_coll == 0) return 0;
        return 2.0 * static_cast<double>(e.obs) / (static_cast<double>(e.f_node) + static_cast<double>(e.f_coll));
    }
    return compute_logdice(e);
}

// ── JSON emitters (write to ostream, always JSON) ───────────────────────

// Aligned pairs (`a:[…] with b:[…] :: a.tuid = b.tuid`): one hit per pair, the target's
// positions after the source's and its names shifted to match, so that `count / freq … by
// a.form, b.lemma` counts the pairs (a name in both queries keeps the source's position).
static MatchSet merge_parallel_pairs(const MatchSet& ms, const NameIndexMap& source_names,
                                     const NameIndexMap& target_names, NameIndexMap& merged_names) {
    MatchSet out;
    const auto& pairs = ms.parallel_matches;
    // every pair comes from the same two queries: the same number of positions on each side
    const size_t offset = pairs.empty() ? 0 : pairs.front().first.positions.size();
    merged_names = source_names;
    for (const auto& [name, idx] : target_names) merged_names.emplace(name, offset + idx);
    out.matches.reserve(pairs.size());
    for (const auto& [s, t] : pairs) {
        Match m = s;
        const bool ends = !s.span_ends.empty() || !t.span_ends.empty();
        if (ends && m.span_ends.empty())
            for (size_t i = 0; i < s.positions.size(); ++i) m.span_ends.push_back(s.positions[i]);
        for (size_t i = 0; i < t.positions.size(); ++i) {
            m.positions.push_back(t.positions[i]);
            if (ends) m.span_ends.push_back(t.span_ends.empty() ? t.positions[i] : t.span_ends[i]);
        }
        // region anchors (`a:<s …> with b:<s …>`): the target's, beside the source's (a name in both
        // keeps the source's)
        for (const auto& [name, rr] : t.named_regions) m.named_regions.emplace(name, rr);
        // a token-group target (`b:<sg>`): its properties and id, for `tabulate b.tuid, b.id`
        if (!s.token_group_match && t.token_group_match) m.token_group_props = t.token_group_props;
        out.matches.push_back(std::move(m));
    }
    out.pair_source_width = offset;
    out.num_tokens = offset + (pairs.empty() ? 0 : pairs.front().second.positions.size());
    out.total_count = out.matches.size();
    return out;
}

static void emit_count_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms,
                            const GroupCommand& cmd, const NameIndexMap& name_map, size_t group_limit,
                            size_t child_limit) {
    if (cmd.fields.empty() && cmd.query_name.empty()) {
        out << "{\"ok\": false, \"error\": \"count/group requires 'by' clause\"}\n";
        return;
    }
    try {
    if (cmd.fields.size() >= 2) {
        // P6.6: top group_limit values of the first field, child_limit below each
        const GroupTree tree = group_tree(corpus, ms, cmd.fields, name_map, group_limit, child_limit);
        out << "{\"ok\": true, \"operation\": \"count\", \"last_command\": \"count\", \"result\": {\n";
        out << "  \"total_matches\": " << tree.total << ",\n";
        out << "  \"groups\": " << tree.groups << ",\n";
        out << "  \"top_groups\": " << tree.top_groups << ",\n";
        out << "  \"groups_returned\": " << tree.top.size() << ",\n";
        out << "  \"child_limit\": " << child_limit << ",\n";
        out << "  \"fields\": [";
        for (size_t i = 0; i < cmd.fields.size(); ++i) { if (i > 0) out << ", "; out << jstr(cmd.fields[i]); }
        out << "],\n";
        emit_group_tree_json(out, cmd.fields, tree);
        out << "\n}}\n";
        return;
    }
    // P7.1: only the returned rows are decoded (top group_limit by count)
    GroupRows gr = group_rows(corpus, ms, cmd.fields, name_map, group_limit,
                              cmd.fields.size() == 1 && corpus.is_multivalue(cmd.fields[0]));
    const auto& sorted = gr.rows;
    size_t total = gr.total;
    size_t g_end = (group_limit > 0 && group_limit < sorted.size()) ? group_limit : sorted.size();

    out << "{\"ok\": true, \"operation\": \"count\", \"last_command\": \"count\", \"result\": {\n";
    out << "  \"total_matches\": " << total << ",\n";
    out << "  \"groups\": " << gr.groups << ",\n";
    out << "  \"groups_returned\": " << g_end << ",\n";
    out << "  \"fields\": [";
    for (size_t i = 0; i < cmd.fields.size(); ++i) { if (i > 0) out << ", "; out << jstr(cmd.fields[i]); }
    out << "],\n";
    {
        out << "  \"rows\": [\n";
        for (size_t i = 0; i < g_end; ++i) {
            if (i > 0) out << ",\n";
            double pct = 100.0 * static_cast<double>(sorted[i].second) / static_cast<double>(total);
            out << "    {\"key\": " << jstr(sorted[i].first) << ", \"count\": " << sorted[i].second
                << ", \"pct\": " << pct << "}";
        }
        out << "\n  ]\n}}\n";
    }
    } catch (const std::exception& e) {
        // the rows written so far would leave broken JSON before the error
        if (auto* os = dynamic_cast<std::ostringstream*>(&out)) { os->str(""); os->clear(); }
        out << "{\"ok\": false, \"error\": " << jstr(e.what()) << "}\n";
    }
}

static void emit_stats_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms,
                            const GroupCommand& cmd, const NameIndexMap& name_map) {
    if (cmd.stats_metrics.empty()) {
        out << "{\"ok\": false, \"error\": \"stats requires at least one metric\"}\n";
        return;
    }
    std::vector<StatsMetricSpec> metrics;
    metrics.reserve(cmd.stats_metrics.size());
    for (const auto& sm : cmd.stats_metrics) {
        StatsMetricSpec spec;
        spec.kind = (sm.kind == GroupCommand::StatMetric::Kind::AVG)
                        ? StatsMetricSpec::Kind::Avg
                        : StatsMetricSpec::Kind::Median;
        spec.expr = sm.expr;
        metrics.push_back(std::move(spec));
    }
    std::vector<StatsRowResult> rows;
    if (!compute_stats_rows(corpus, ms, name_map, cmd.fields, metrics, rows)) {
        out << "{\"ok\": false, \"error\": \"failed to compute stats\"}\n";
        return;
    }
    auto metric_name = [](const GroupCommand::StatMetric& sm) {
        return std::string(sm.kind == GroupCommand::StatMetric::Kind::AVG ? "avg(" : "median(")
             + sm.expr + ")";
    };
    out << "{\"ok\": true, \"operation\": \"stats\", \"last_command\": \"stats\", \"result\": {\n";
    out << "  \"by\": [";
    for (size_t i = 0; i < cmd.fields.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(cmd.fields[i]);
    }
    out << "],\n  \"metrics\": [";
    for (size_t i = 0; i < cmd.stats_metrics.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(metric_name(cmd.stats_metrics[i]));
    }
    out << "],\n  \"rows\": [\n";
    for (size_t ri = 0; ri < rows.size(); ++ri) {
        if (ri > 0) out << ",\n";
        const auto& row = rows[ri];
        out << "    {\"key\": " << jstr(row.key)
            << ", \"n_total\": " << row.n_total
            << ", \"values\": [";
        for (size_t mi = 0; mi < row.metrics.size(); ++mi) {
            if (mi > 0) out << ", ";
            const auto& mr = row.metrics[mi];
            out << "{\"n_valid\": " << mr.n_valid << ", \"value\": ";
            if (mr.has_value) out << mr.value;
            else out << "null";
            out << "}";
        }
        out << "]}";
    }
    out << "\n  ]\n}}\n";
}

static void freq_build_counts(const Corpus& corpus, const MatchSet& ms,
                              const GroupCommand& cmd, const ProgramOptions& opts,
                              const NameIndexMap& name_map,
                              std::map<std::string, size_t>& counts,
                              size_t& total_matches) {
    counts.clear();
    if (ms.aggregate_buckets) {
        ms.aggregate_buckets->for_each_bucket([&](const int64_t* key, size_t len, size_t c) {
            counts[decode_aggregate_bucket_key(*ms.aggregate_buckets, key, len)] += c;
        });
    } else {
        for (const auto& m : ms.matches) ++counts[make_key(corpus, m, name_map, cmd.fields)];
    }
    if (cmd.fields.size() == 1 && corpus.is_multivalue(cmd.fields[0])) {
        std::map<std::string, size_t> exploded;
        for (const auto& [key, count] : counts) {
            if (key.find('|') != std::string::npos) {
                size_t s = 0;
                while (s < key.size()) {
                    size_t p = key.find('|', s);
                    if (p == std::string::npos) p = key.size();
                    std::string comp = key.substr(s, p - s);
                    if (!comp.empty()) exploded[comp] += count;
                    s = p + 1;
                }
            } else {
                exploded[key] += count;
            }
        }
        counts = std::move(exploded);
    }
    total_matches = ms.aggregate_buckets ? ms.aggregate_buckets->total_hits : ms.matches.size();
}

struct FreqSrc {
    std::string label;
    const MatchSet* ms;
    const NameIndexMap* nm;
};

static void emit_freq_compare_json(std::ostream& out, const Corpus& corpus, const std::vector<FreqSrc>& srcs,
                                   const GroupCommand& cmd, const ProgramOptions& opts) {
    if (cmd.fields.empty()) {
        out << "{\"ok\": false, \"error\": \"freq requires 'by' clause\"}\n";
        return;
    }
    std::vector<std::map<std::string, size_t>> counts_per(srcs.size());
    std::vector<size_t> totals(srcs.size());
    for (size_t i = 0; i < srcs.size(); ++i)
        freq_build_counts(corpus, *srcs[i].ms, cmd, opts, *srcs[i].nm, counts_per[i], totals[i]);

    std::set<std::string> all_keys;
    for (const auto& m : counts_per)
        for (const auto& [k, c] : m)
            all_keys.insert(k);
    std::vector<std::string> sorted_keys(all_keys.begin(), all_keys.end());
    std::sort(sorted_keys.begin(), sorted_keys.end(),
              [&](const std::string& a, const std::string& b) {
                  size_t sa = 0, sb = 0;
                  for (const auto& m : counts_per) {
                      auto ia = m.find(a), ib = m.find(b);
                      if (ia != m.end()) sa += ia->second;
                      if (ib != m.end()) sb += ib->second;
                  }
                  if (sa != sb) return sa > sb;
                  return compare_group_keys(a, b);
              });

    const double corpus_size = static_cast<double>(stats_corpus_size(corpus, opts.stats.get()));   // EF-12: N
    auto freq_spec = resolve_freq_subcorpus_spec(corpus, cmd.fields);
    const bool use_subcorpus_ipm = freq_spec.has_value();
    std::unordered_map<std::string, double> subcorpus_sizes =
            use_subcorpus_ipm
                ? build_freq_subcorpus_sizes(*freq_spec, sorted_keys, corpus_size, opts.stats.get())
                : std::unordered_map<std::string, double>{};
    auto ipm_denom = [&](const std::string& key) -> double {
        if (use_subcorpus_ipm) {
            auto it = subcorpus_sizes.find(key);
            if (it != subcorpus_sizes.end()) return it->second;
        }
        return corpus_size;
    };

    out << "{\"ok\": true, \"operation\": \"freq\", \"last_command\": \"freq\", \"result\": {\n";
    out << "  \"compare_queries\": [";
    for (size_t i = 0; i < srcs.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(srcs[i].label);
    }
    out << "],\n  \"corpus_size\": " << stats_corpus_size(corpus, opts.stats.get()) << ",\n";
    out << "  \"freq_mode\": \"compare\",\n";
    out << "  \"per_subcorpus_ipm\": " << (use_subcorpus_ipm ? "true" : "false") << ",\n";
    out << "  \"fields\": [";
    for (size_t i = 0; i < cmd.fields.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(cmd.fields[i]);
    }
    out << "],\n  \"totals_per_query\": {";
    for (size_t i = 0; i < srcs.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(srcs[i].label) << ": " << totals[i];
    }
    out << "},\n  \"rows\": [\n";
    for (size_t ri = 0; ri < sorted_keys.size(); ++ri) {
        const std::string& key = sorted_keys[ri];
        if (ri > 0) out << ",\n";
        double denom = ipm_denom(key);
        out << "    {\"key\": " << jstr(key);
        if (use_subcorpus_ipm) out << ", \"subcorpus_size\": " << static_cast<size_t>(denom);
        out << ", \"queries\": {";
        for (size_t qi = 0; qi < srcs.size(); ++qi) {
            if (qi > 0) out << ", ";
            size_t c = 0;
            auto it = counts_per[qi].find(key);
            if (it != counts_per[qi].end()) c = it->second;
            double pct = totals[qi] > 0 ? 100.0 * static_cast<double>(c) / static_cast<double>(totals[qi]) : 0.0;
            double ipm = 1e6 * static_cast<double>(c) / denom;
            double q_ipm = totals[qi] > 0
                ? 1e6 * static_cast<double>(c) / static_cast<double>(totals[qi])
                : 0.0;
            out << jstr(srcs[qi].label) << ": {\"count\": " << c
                      << ", \"pct\": " << pct
                      << ", \"ipm\": " << std::fixed << std::setprecision(2) << ipm
                      << ", \"q_ipm\": " << q_ipm;
            if (use_subcorpus_ipm) {
                double rf_pct = denom > 0 ? 100.0 * static_cast<double>(c) / denom : 0.0;
                out << ", \"rf_pct\": " << std::setprecision(4) << rf_pct;
            }
            out << "}";
        }
        out << "}}";
    }
    out << "\n  ]\n}}\n";
}

static void emit_freq_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms,
                           const GroupCommand& cmd, const ProgramOptions& opts, const NameIndexMap& name_map,
                           const std::string& source_query_name) {
    if (cmd.fields.empty() && cmd.query_name.empty()) {
        out << "{\"ok\": false, \"error\": \"freq requires 'by' clause\"}\n";
        return;
    }
    try {
    // every row (freq is not paged); sorted by count, then key
    GroupRows gr = group_rows(corpus, ms, cmd.fields, name_map, 0,
                              cmd.fields.size() == 1 && corpus.is_multivalue(cmd.fields[0]));
    const auto& sorted = gr.rows;
    const size_t total_matches = gr.total;
    const double corpus_size = static_cast<double>(stats_corpus_size(corpus, opts.stats.get()));   // EF-12: N

    // Per-subcorpus IPM: when grouping by a single region attribute, use per-group
    // token counts as IPM denominator for meaningful relative frequencies.
    auto freq_spec = resolve_freq_subcorpus_spec(corpus, cmd.fields);
    const bool use_subcorpus_ipm = freq_spec.has_value();
    std::vector<std::string> sorted_keys;
    sorted_keys.reserve(sorted.size());
    for (const auto& kv : sorted) sorted_keys.push_back(kv.first);
    std::unordered_map<std::string, double> subcorpus_sizes =
            use_subcorpus_ipm
                ? build_freq_subcorpus_sizes(*freq_spec, sorted_keys, corpus_size, opts.stats.get())
                : std::unordered_map<std::string, double>{};

    auto ipm_denom = [&](const std::string& key) -> double {
        if (use_subcorpus_ipm) {
            auto it = subcorpus_sizes.find(key);
            if (it != subcorpus_sizes.end()) return it->second;
        }
        return corpus_size;
    };

    out << "{\"ok\": true, \"operation\": \"freq\", \"last_command\": \"freq\", \"result\": {\n";
    out << "  \"corpus_size\": " << stats_corpus_size(corpus, opts.stats.get()) << ",\n";
    out << "  \"total_matches\": " << total_matches << ",\n";
    out << "  \"freq_mode\": \"single\",\n";
    out << "  \"source_query\": " << jstr(source_query_name) << ",\n";
    out << "  \"per_subcorpus_ipm\": " << (use_subcorpus_ipm ? "true" : "false") << ",\n";
    out << "  \"fields\": [";
    for (size_t i = 0; i < cmd.fields.size(); ++i) { if (i > 0) out << ", "; out << jstr(cmd.fields[i]); }
    out << "],\n  \"rows\": [\n";
    for (size_t i = 0; i < sorted.size(); ++i) {
        if (i > 0) out << ",\n";
        double denom = ipm_denom(sorted[i].first);
        double ipm = 1e6 * static_cast<double>(sorted[i].second) / denom;
        double pct = total_matches > 0
            ? 100.0 * static_cast<double>(sorted[i].second) / static_cast<double>(total_matches)
            : 0.0;
        out << "    {\"key\": " << jstr(sorted[i].first) << ", \"count\": " << sorted[i].second
            << ", \"pct\": " << pct
            << ", \"ipm\": " << std::fixed << std::setprecision(2) << ipm;
        if (use_subcorpus_ipm) {
            double rf_pct = denom > 0
                ? 100.0 * static_cast<double>(sorted[i].second) / denom
                : 0.0;
            out << ", \"rf_pct\": " << std::setprecision(4) << rf_pct
                << ", \"subcorpus_size\": " << static_cast<size_t>(denom);
        }
        out << "}";
    }
    out << "\n  ]\n}}\n";
    } catch (const std::exception& e) {
        // the rows written so far would leave broken JSON before the error
        if (auto* os = dynamic_cast<std::ostringstream*>(&out)) { os->str(""); os->clear(); }
        out << "{\"ok\": false, \"error\": " << jstr(e.what()) << "}\n";
    }
}

static void emit_size_json(std::ostream& out, const MatchSet& ms) {
    size_t n = ms.aggregate_buckets ? ms.aggregate_buckets->total_hits : ms.matches.size();
    out << "{\"ok\": true, \"operation\": \"size\", \"last_command\": \"size\", \"result\": " << n << "}\n";
}

static bool is_multi_value_field(const Corpus& corpus, const std::string& field) {
    if (field.size() >= 5 && (field.compare(0, 5, "tcnt(") == 0 || field.compare(0, 5, "gaps(") == 0)) return false;
    std::string attr_spec = field;
    if (field.rfind("match.", 0) == 0 && field.size() > 6) {
        attr_spec = field.substr(6);
    } else {
        auto dot = field.find('.');
        if (dot != std::string::npos && dot > 0)
            attr_spec = field.substr(dot + 1);
    }
    // Multivalue positional attr
    if (corpus.is_multivalue(attr_spec))
        return true;
    // Overlapping/nested region attr
    RegionAttrParts parts;
    if (split_region_attr_name(attr_spec, parts) &&
        corpus.has_structure(parts.struct_name)) {
        const auto& sa = corpus.structure(parts.struct_name);
        if (!resolve_region_attr_key(sa, parts.struct_name, parts.attr_name))
            return false;
        return corpus.is_overlapping(parts.struct_name)
            || corpus.is_nested(parts.struct_name);
    }
    return false;
}

static void emit_field_json(std::ostream& out, const std::string& val, bool is_multi) {
    if (is_multi && val.find('|') != std::string::npos) {
        out << '[';
        size_t start = 0;
        bool first = true;
        while (start < val.size()) {
            size_t p = val.find('|', start);
            if (p == std::string::npos) p = val.size();
            if (!first) out << ", ";
            out << jstr(val.substr(start, p - start));
            first = false;
            start = p + 1;
        }
        out << ']';
    } else {
        out << jstr(val);
    }
}

/// The sentence around a tabulate row, so a UI can show the example in context: the sentence's
/// forms, the indices of the hit's own tokens in it (query tokens and bound subtrees, so a gap
/// stays unmarked), the document and the first hit token's id. Without `s` regions: 15 tokens
/// on either side.
static void emit_row_context_json(std::ostream& out, const Corpus& corpus, const Match& m,
                                  size_t pair_source_width = 0) {
    // an aligned pair has its two sides in different sentences or texts: the example is the source's
    // sentence, not a hull from one to the other
    Match src;
    if (pair_source_width > 0 && pair_source_width < m.positions.size()) {
        src.positions.assign(m.positions.begin(), m.positions.begin() + pair_source_width);
        if (!m.span_ends.empty()) src.span_ends.assign(m.span_ends.begin(), m.span_ends.begin() + pair_source_width);
    }
    std::vector<CorpusPos> hit = (src.positions.empty() ? m : src).matched_positions();
    if (hit.empty() || !corpus.has_attr("form")) { out << "null"; return; }
    std::sort(hit.begin(), hit.end());
    hit.erase(std::unique(hit.begin(), hit.end()), hit.end());
    Match hull;
    hull.positions = {hit.front()};
    hull.span_ends = {hit.back()};
    CorpusPos lo = 0, hi = 0;
    context_bounds(corpus, hull, 15, true, lo, hi);
    if (hi - lo > 200) { lo = std::max(lo, hit.front() - 60); hi = std::min(hi, hit.back() + 60); }
    const auto& form = corpus.attr("form");
    out << "{\"doc_id\": " << jstr(std::string(lookup_doc_id(corpus, hit.front())))
        << ", \"tok_id\": " << jstr(fragment_tok_id(corpus, hit.front())) << ", \"tokens\": [";
    for (CorpusPos p = lo; p <= hi; ++p) out << (p == lo ? "" : ", ") << jstr(std::string(form.value_at(p)));
    out << "], \"hit\": [";
    bool first = true;
    for (CorpusPos p : hit) {
        if (p < lo || p > hi) continue;
        out << (first ? "" : ", ") << (p - lo);
        first = false;
    }
    out << "]}";
}

/// `base`: ms.matches[0] is hit number `base` of the set (a sorted page, P7.10).
static void emit_tabulate_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms,
                               const GroupCommand& cmd, const NameIndexMap& name_map, size_t base = 0) {
    if (cmd.fields.empty()) {
        out << "{\"ok\": false, \"error\": \"tabulate requires at least one field\"}\n";
        return;
    }
    try {
    const size_t n = base + ms.matches.size();
    const size_t start = std::max(base, std::min(cmd.tabulate_offset, n));
    const size_t end = std::min(start + cmd.tabulate_limit, n);
    const size_t total_hits = ms.total_count > 0 ? ms.total_count : n;

    std::vector<bool> field_is_multi(cmd.fields.size(), false);
    for (size_t f = 0; f < cmd.fields.size(); ++f)
        field_is_multi[f] = is_multi_value_field(corpus, cmd.fields[f]);

    out << "{\"ok\": true, \"operation\": \"tabulate\", \"last_command\": \"tabulate\", \"result\": {\n";
    out << "  \"fields\": [";
    for (size_t i = 0; i < cmd.fields.size(); ++i) { if (i > 0) out << ", "; out << jstr(cmd.fields[i]); }
    out << "],\n  \"total_matches\": " << total_hits << ",\n";
    out << "  \"offset\": " << cmd.tabulate_offset << ",\n";
    out << "  \"limit\": " << cmd.tabulate_limit << ",\n";
    out << "  \"rows_returned\": " << (end - start) << ",\n  \"rows\": [\n";
    for (size_t i = start; i < end; ++i) {
        if (i > start) out << ",\n";
        out << "    [";
        for (size_t f = 0; f < cmd.fields.size(); ++f) {
            if (f > 0) out << ", ";
            std::string val = read_tabulate_field(corpus, ms.matches[i - base], name_map, cmd.fields[f]);
            emit_field_json(out, val, field_is_multi[f]);
        }
        out << "]";
    }
    // per row, the example in its sentence (not a column: a UI shows it on demand)
    out << "\n  ],\n  \"row_contexts\": [\n";
    for (size_t i = start; i < end; ++i) {
        out << (i > start ? ",\n    " : "    ");
        emit_row_context_json(out, corpus, ms.matches[i - base], ms.pair_source_width);
    }
    out << "\n  ]\n}}\n";
    } catch (const std::exception& e) {
        // the rows written so far would leave broken JSON before the error
        if (auto* os = dynamic_cast<std::ostringstream*>(&out)) { os->str(""); os->clear(); }
        out << "{\"ok\": false, \"error\": " << jstr(e.what()) << "}\n";
    }
}

static void emit_describe_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms,
                               const GroupCommand& cmd, const NameIndexMap& name_map) {
    const size_t n = ms.matches.size();
    const size_t start = std::min(cmd.tabulate_offset, n);
    const size_t end = std::min(start + cmd.tabulate_limit, n);
    const size_t total_hits = ms.total_count > 0 ? ms.total_count : n;

    auto is_region_only_match = [&](const Match& m) {
        return m.token_group_match || (!m.named_regions.empty() && name_map.empty());
    };

    out << "{\"ok\": true, \"operation\": \"describe\", \"last_command\": \"describe\", \"result\": {\n";
    out << "  \"total_matches\": " << total_hits << ",\n";
    out << "  \"offset\": " << cmd.tabulate_offset << ",\n";
    out << "  \"limit\": " << cmd.tabulate_limit << ",\n";
    out << "  \"rows_returned\": " << (end - start) << ",\n";
    out << "  \"rows\": [\n";
    for (size_t i = start; i < end; ++i) {
        if (i > start) out << ",\n";
        const auto& m = ms.matches[i];
        const bool region_only = is_region_only_match(m);
        out << "    {\"match_index\": " << i
            << ", \"match_start\": " << m.first_pos()
            << ", \"match_end\": " << m.last_pos()
            << ", \"kind\": " << jstr(region_only ? "region" : "token");

        if (region_only) {
            out << ", \"regions\": [";
            bool first_region = true;
            for (const auto& [label, rr] : m.named_regions) {
                if (!corpus.has_structure(rr.struct_name)) continue;
                const auto& sa = corpus.structure(rr.struct_name);
                if (rr.region_idx >= sa.region_count()) continue;
                if (!first_region) out << ", ";
                first_region = false;
                Region r = sa.get(rr.region_idx);
                out << "{\"label\": " << jstr(label)
                    << ", \"type\": " << jstr(rr.struct_name)
                    << ", \"index\": " << rr.region_idx
                    << ", \"start\": " << r.start
                    << ", \"end\": " << r.end
                    << ", \"attrs\": {";
                const auto& ra = sa.region_attr_names();
                bool first_ra = true;
                for (size_t j = 0; j < ra.size(); ++j) {
                    std::string_view rv = sa.region_value(ra[j], rr.region_idx);
                    if (!describe_emit_attr(ra[j], rv)) continue;
                    if (!first_ra) out << ", ";
                    first_ra = false;
                    out << jstr(ra[j]) << ": " << jstr(std::string(rv));
                }
                out << "}}";
            }
            out << "]";
            if (!m.token_group_props.empty()) {
                out << ", \"token_group_props\": {";
                bool first_prop = true;
                for (size_t j = 0; j < m.token_group_props.size(); ++j) {
                    const auto& [pk, pv] = m.token_group_props[j];
                    if (!pk.empty() && pk[0] == '@') continue;   // the group's id and layer, not properties
                    if (!describe_emit_attr(pk, pv)) continue;
                    if (!first_prop) out << ", ";
                    first_prop = false;
                    out << jstr(pk) << ": " << jstr(pv);
                }
                out << "}";
            }
        } else {
            out << ", \"tokens\": [";
            bool first_tok = true;
            const auto& attr_names = corpus.attr_names();
            for (size_t t = 0; t < m.positions.size(); ++t) {
                if (m.positions[t] == NO_HEAD) continue;
                CorpusPos span_end = (!m.span_ends.empty()) ? m.span_ends[t] : m.positions[t];
                for (CorpusPos p = m.positions[t]; p <= span_end; ++p) {
                    if (!first_tok) out << ", ";
                    first_tok = false;
                    out << "{\"corpus_pos\": " << p;
                    for (const auto& attr_name : attr_names) {
                        if (!corpus.has_attr(attr_name)) continue;
                        auto val = corpus.attr(attr_name).value_at(p);
                        if (!describe_emit_attr(attr_name, val)) continue;
                        out << ", " << jstr(attr_name) << ": " << jstr(val);
                    }
                    out << "}";
                }
            }
            out << "]";
        }
        out << "}";
    }
    out << "\n  ]\n}}\n";
}

static void emit_raw_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms) {
    const auto& form = corpus.attr("form");
    out << "{\"ok\": true, \"operation\": \"raw\", \"last_command\": \"raw\", \"result\": [\n";
    for (size_t i = 0; i < ms.matches.size(); ++i) {
        if (i > 0) out << ",\n";
        auto positions = ms.matches[i].matched_positions();
        out << "  {\"positions\": [";
        for (size_t j = 0; j < positions.size(); ++j) { if (j > 0) out << ", "; out << positions[j]; }
        out << "], \"tokens\": [";
        for (size_t j = 0; j < positions.size(); ++j) {
            if (j > 0) out << ", ";
            out << jstr(std::string(form.value_at(positions[j])));
        }
        out << "]}";
    }
    out << "\n]}\n";
}

/// `coll` counts over materialised hits (the sink path counts in the executor).
static CollCounts count_coll_hits(const Corpus& corpus, const PositionalAttr& pa, const MatchSet& ms,
                                  const GroupCommand& cmd, int left, int right,
                                  const NameIndexMap& name_map, const NameIndexMap* target_name_map,
                                  const PositionSet* inside = nullptr, bool per_hit = false) {
    CollCounter counter(pa, left, right, corpus.size());
    counter.set_per_hit(per_hit);
    counter.set_inside(inside);   // EF-12: collocates outside the subcorpus do not count
    auto envelope = [&](const Match& m) {
        if (m.named_dep_subtrees.empty()) {
            counter.add_envelope(m.first_pos(), m.last_pos());
        } else {
            auto matched = m.matched_positions();
            counter.add_envelope(m.first_pos(), m.last_pos(), &matched);
        }
    };
    if (!ms.parallel_matches.empty()) {
        for (const auto& [s, t] : ms.parallel_matches) {
            if (cmd.coll_on_label.empty()) {
                envelope(s);
            } else {
                CorpusPos hub =
                        resolve_token_label_pair(s, name_map, t, target_name_map, cmd.coll_on_label);
                if (hub == NO_HEAD) continue;
                std::vector<CorpusPos> excl = s.matched_positions();
                for (CorpusPos p : t.matched_positions()) excl.push_back(p);
                counter.add_hub(hub, excl);
            }
        }
    } else {
        for (const auto& m : ms.matches) {
            if (cmd.coll_on_label.empty()) {
                envelope(m);
            } else {
                CorpusPos hub = resolve_name(m, name_map, cmd.coll_on_label);
                if (hub == NO_HEAD) continue;
                counter.add_hub(hub, m.matched_positions());
            }
        }
    }
    return counter.finish();
}

static std::string coll_attr_of(const Corpus& corpus, const GroupCommand& cmd) {
    std::string coll_attr = "lemma";
    if (!cmd.fields.empty()) coll_attr = cmd.fields[0];
    if (!corpus.has_attr(coll_attr)) coll_attr = "form";
    return coll_attr;
}

// `dcoll … by attr, attr2`: attr2 is tallied per collocate (the relation it comes in,
// its upos, …); "" = none
static std::string dcoll_breakdown_name(const GroupCommand& cmd) {
    return cmd.type == CommandType::DCOLL && cmd.fields.size() >= 2 ? cmd.fields[1] : std::string();
}

static void emit_coll_result_json(std::ostream& out, const Corpus& corpus, const GroupCommand& cmd,
                                  const ProgramOptions& opts, const CollCounts& cc, size_t coll_match_n);

static void emit_coll_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms,
                           const GroupCommand& cmd, const ProgramOptions& opts,
                           const NameIndexMap& name_map, const NameIndexMap* target_name_map) {
    const auto& pa = corpus.attr(coll_attr_of(corpus, cmd));
    const CollCounts cc = count_coll_hits(corpus, pa, ms, cmd, opts.coll_left, opts.coll_right,
                                          name_map, target_name_map, stats_inside(opts.stats.get()),
                                          opts.coll_count_hits);
    const size_t coll_match_n =
            !ms.parallel_matches.empty() ? ms.parallel_matches.size() : ms.matches.size();
    emit_coll_result_json(out, corpus, cmd, opts, cc, coll_match_n);
}

static void emit_coll_result_json(std::ostream& out, const Corpus& corpus, const GroupCommand& cmd,
                                  const ProgramOptions& opts, const CollCounts& cc, size_t coll_match_n) {
    const std::string coll_attr = coll_attr_of(corpus, cmd);
    const auto& pa = corpus.attr(coll_attr);
    const auto stop_ids = build_stoplist_ids(pa, opts.coll_stoplist);
    std::vector<std::string> measures = opts.coll_measures;
    if (measures.empty()) measures = {"logdice"};
    const auto& obs_counts = cc.items;
    const size_t total_window_positions = cc.total;

    std::vector<CollEntry> entries;
    // EF-12: under `use` the subcorpus is the corpus (N, the collocate's frequency)
    const size_t N = static_cast<size_t>(stats_corpus_size(corpus, opts.stats.get()));
    const StatsFreqs freqs(corpus, opts.stats.get(), coll_attr);
    for (const auto& [id, obs] : obs_counts) {
        if (stop_ids.count(id)) continue;
        if (obs < opts.coll_min_freq) continue;
        std::string w = std::string(pa.lexicon().get(id));
        if (w.empty()) continue;
        entries.push_back({id, std::move(w), obs, static_cast<size_t>(freqs.of(id)), total_window_positions, N});
    }
    std::sort(entries.begin(), entries.end(), [&](const CollEntry& a, const CollEntry& b) {
        // ties: more observations first, then by value (deterministic order)
        const double ma = compute_measure(measures[0], a), mb = compute_measure(measures[0], b);
        if (ma != mb) return ma > mb;
        if (a.obs != b.obs) return a.obs > b.obs;
        return a.form < b.form;
    });
    size_t show = std::min(entries.size(), opts.coll_max_items);

    out << "{\"ok\": true, \"operation\": \"coll\", \"last_command\": \"coll\", \"result\": {\n";
    out << "  \"attribute\": " << jstr(coll_attr) << ",\n";
    out << "  \"window\": [" << opts.coll_left << ", " << opts.coll_right << "],\n";
    if (!cmd.coll_on_label.empty())
        out << "  \"on\": " << jstr(cmd.coll_on_label) << ",\n";
    out << "  \"matches\": " << coll_match_n << ",\n";
    out << "  \"stoplist\": " << opts.coll_stoplist << ",\n";
    out << "  \"measures\": [";
    for (size_t i = 0; i < measures.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(measures[i]);
    }
    out << "],\n  \"collocates\": [\n";
    for (size_t i = 0; i < show; ++i) {
        if (i > 0) out << ",\n";
        out << "    {\"word\": " << jstr(entries[i].form) << ", \"obs\": " << entries[i].obs
            << ", \"freq\": " << entries[i].f_coll;
        for (const auto& meas : measures)
            out << ", " << jstr(meas) << ": " << std::fixed << std::setprecision(3)
                << compute_measure(meas, entries[i]);
        out << "}";
    }
    out << "\n  ]\n}}\n";
}

/// `dcoll` counts over materialised hits.
static CollCounts count_dcoll_hits(const Corpus& corpus, const PositionalAttr& pa, const MatchSet& ms,
                                   const GroupCommand& cmd, const NameIndexMap& name_map,
                                   const NameIndexMap* target_name_map, const PositionSet* inside = nullptr) {
    DcollCounter counter(corpus, pa, cmd.relations, cmd.dcoll_layer);
    counter.set_inside(inside);   // EF-12: relatives outside the subcorpus do not count
    const std::string bd = dcoll_breakdown_name(cmd);
    if (!bd.empty() && corpus.has_attr(bd)) counter.set_breakdown(&corpus.attr(bd));
    auto emit_one = [&](const Match& m, const Match* tgt) {
        CorpusPos node_pos = m.first_pos();
        if (!cmd.dcoll_anchor.empty()) {
            CorpusPos ap = tgt ? resolve_token_label_pair(m, name_map, *tgt, target_name_map, cmd.dcoll_anchor)
                               : resolve_name(m, name_map, cmd.dcoll_anchor);
            if (ap != NO_HEAD) node_pos = ap;
        }
        counter.add_node(node_pos);
    };
    if (!ms.parallel_matches.empty()) {
        for (const auto& [s, t] : ms.parallel_matches)
            emit_one(s, &t);
    } else {
        for (const auto& m : ms.matches)
            emit_one(m, nullptr);
    }
    return counter.finish();
}

static void emit_dcoll_result_json(std::ostream& out, const Corpus& corpus, const GroupCommand& cmd,
                                   const ProgramOptions& opts, const CollCounts& cc, size_t dcoll_match_n);

static void emit_dcoll_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms,
                            const GroupCommand& cmd, const NameIndexMap& name_map,
                            const NameIndexMap* target_name_map,
                            const ProgramOptions& opts) {
    if (!corpus.has_deps() && dcoll_uses_basic_tree(cmd)) {
        out << "{\"ok\": false, \"error\": \"dcoll requires dependency index\"}\n";
        return;
    }
    const std::string bd = dcoll_breakdown_name(cmd);
    if (!bd.empty() && !corpus.has_attr(bd)) {
        out << "{\"ok\": false, \"error\": " << jstr("dcoll: unknown attribute " + bd + " after `by …,`") << "}\n";
        return;
    }
    const auto& pa = corpus.attr(coll_attr_of(corpus, cmd));
    const CollCounts cc = count_dcoll_hits(corpus, pa, ms, cmd, name_map, target_name_map,
                                           stats_inside(opts.stats.get()));
    const size_t n = !ms.parallel_matches.empty() ? ms.parallel_matches.size() : ms.matches.size();
    emit_dcoll_result_json(out, corpus, cmd, opts, cc, n);
}

/// P7.8: `coll` / `dcoll` (`cmd`, relations already resolved) on a set whose hits
/// are not in memory: counted in the executor (a hit sink) instead of
/// materialising them. False (nothing written): the set is kept or parallel, or
/// the query has per-hit filters; count over its hits.
static bool sink_coll_json(std::ostream& out, const Corpus& corpus, HitSet& hs, const GroupCommand& cmd,
                           const ProgramOptions& opts, ExecProgress* progress) {
    if (hs.materialised || hs.parallel() || hs.hits_changed()) return false;
    const bool coll = cmd.type == CommandType::COLL;
    if (!coll && !corpus.has_deps() && dcoll_uses_basic_tree(cmd)) return false;
    const Statement& st = hs.st();
    QueryExecutor ex(corpus);
    setup_executor(ex, hs, progress);
    if (!ex.may_sink_hits(st.query)) return false;
    auto index_of = [&](const std::string& label, int missing) -> int {
        if (label.empty()) return -1;
        auto it = hs.nm.find(label);
        return it == hs.nm.end() ? missing : static_cast<int>(it->second);
    };
    const auto& pa = corpus.attr(coll_attr_of(corpus, cmd));
    std::optional<CollCounter> cc;
    std::optional<DcollCounter> dc;
    std::unique_ptr<HitSink> sink;
    if (coll) {
        cc.emplace(pa, opts.coll_left, opts.coll_right, corpus.size());
        cc->set_inside(stats_inside(opts.stats.get()));
        cc->set_per_hit(opts.coll_count_hits);
        sink = std::make_unique<CollHitSink>(*cc, index_of(cmd.coll_on_label, -2));
    } else {
        const std::string bd = dcoll_breakdown_name(cmd);
        if (!bd.empty() && !corpus.has_attr(bd)) return false;   // emit_dcoll_json reports it
        dc.emplace(corpus, pa, cmd.relations, cmd.dcoll_layer);
        dc->set_inside(stats_inside(opts.stats.get()));
        if (!bd.empty()) dc->set_breakdown(&corpus.attr(bd));
        sink = std::make_unique<DcollHitSink>(*dc, index_of(cmd.dcoll_anchor, -1));
    }
    ex.set_hit_sink(sink.get());
    // at most one hit kept: when they do not all reach the sink, this pass was the
    // count materialise() starts with
    MatchSet ms = ex.execute(st.query, 1, true, 0, 0, 0, 1);
    if (ms.total_exact) hs.know_total(ms.total_count, true);
    if (!ms.total_exact || ex.sink_hits() != ms.total_count) return false;
    if (coll) emit_coll_result_json(out, corpus, cmd, opts, cc->finish(), ms.total_count);
    else emit_dcoll_result_json(out, corpus, cmd, opts, dc->finish(), ms.total_count);
    return true;
}

static void emit_dcoll_result_json(std::ostream& out, const Corpus& corpus, const GroupCommand& cmd,
                                   const ProgramOptions& opts, const CollCounts& cc, size_t dcoll_match_n) {
    const std::string coll_attr = coll_attr_of(corpus, cmd);
    const auto& pa = corpus.attr(coll_attr);
    const auto stop_ids = build_stoplist_ids(pa, opts.coll_stoplist);
    std::vector<std::string> measures = opts.coll_measures;
    if (measures.empty()) measures = {"logdice"};
    const auto& obs_counts = cc.items;
    const size_t total_related = cc.total;

    // the collocate's frequency and N in the same space as `obs` (dcoll_totals.h)
    // EF-12: under `use`, counted inside the subcorpus (subcorpus_stats.h)
    const auto in_sub = stats_dcoll_counts(corpus, opts.stats.get(), coll_attr, opts.dcoll_baseline, cmd.relations,
                                           cmd.dcoll_layer);
    const DcollTotals totals = in_sub ? DcollTotals::counted(opts.dcoll_baseline, in_sub)
        : opts.dcoll_baseline == DcollBaseline::Corpus
        ? DcollTotals::corpus(pa, corpus.size()) : DcollTotals::relation(corpus, coll_attr, cc.pairs);
    const bool by_relation = totals.baseline() == DcollBaseline::Relation;
    std::vector<CollEntry> entries;
    const size_t N = totals.total();
    for (const auto& [id, obs] : obs_counts) {
        if (stop_ids.count(id)) continue;
        if (obs < opts.coll_min_freq) continue;
        entries.push_back({id, std::string(pa.lexicon().get(id)), obs, totals.of(id), total_related, N});
    }
    std::sort(entries.begin(), entries.end(), [&](const CollEntry& a, const CollEntry& b) {
        // ties: more observations first, then by value (deterministic order)
        const double ma = compute_measure(measures[0], a), mb = compute_measure(measures[0], b);
        if (ma != mb) return ma > mb;
        if (a.obs != b.obs) return a.obs > b.obs;
        return a.form < b.form;
    });
    size_t show = std::min(entries.size(), opts.coll_max_items);

    out << "{\"ok\": true, \"operation\": \"dcoll\", \"last_command\": \"dcoll\", \"result\": {\n";
    out << "  \"attribute\": " << jstr(coll_attr) << ",\n";
    out << "  \"relations\": [";
    for (size_t i = 0; i < cmd.relations.size(); ++i) { if (i > 0) out << ", "; out << jstr(cmd.relations[i]); }
    out << "],\n";
    if (!cmd.dcoll_anchor.empty()) out << "  \"anchor\": " << jstr(cmd.dcoll_anchor) << ",\n";
    const std::string bd_name = dcoll_breakdown_name(cmd);
    const PositionalAttr* bd_pa = !bd_name.empty() && corpus.has_attr(bd_name) ? &corpus.attr(bd_name) : nullptr;
    const auto bd_map = bd_pa ? breakdown_by_collocate(cc)
                              : std::unordered_map<LexiconId, std::vector<std::pair<LexiconId, size_t>>>{};
    if (bd_pa) out << "  \"breakdown_attribute\": " << jstr(bd_name) << ",\n";
    out << "  \"matches\": " << dcoll_match_n << ",\n";
    out << "  \"stoplist\": " << opts.coll_stoplist << ",\n";
    out << "  \"baseline\": " << jstr(dcoll_baseline_name(totals.baseline())) << ",\n";
    if (by_relation) out << "  \"relation_total\": " << N << ",\n";
    out << "  \"measures\": [";
    for (size_t i = 0; i < measures.size(); ++i) { if (i > 0) out << ", "; out << jstr(measures[i]); }
    out << "],\n  \"collocates\": [\n";
    for (size_t i = 0; i < show; ++i) {
        if (i > 0) out << ",\n";
        out << "    {\"word\": " << jstr(entries[i].form) << ", \"obs\": " << entries[i].obs
            << ", \"freq\": " << StatsFreqs(corpus, opts.stats.get(), coll_attr).of(entries[i].id);
        if (by_relation) out << ", \"relation_freq\": " << entries[i].f_coll;
        for (const auto& meas : measures)
            out << ", " << jstr(meas) << ": " << std::fixed << std::setprecision(3) << compute_measure(meas, entries[i]);
        if (bd_pa) {
            // {"case": 360, "nmod": 5}: the values in order, most frequent first
            out << ", \"breakdown\": {";
            auto it = bd_map.find(entries[i].id);
            if (it != bd_map.end())
                for (size_t k = 0; k < it->second.size(); ++k) {
                    if (k > 0) out << ", ";
                    out << jstr(std::string(bd_pa->lexicon().get(it->second[k].first))) << ": " << it->second[k].second;
                }
            out << "}";
        }
        out << "}";
    }
    out << "\n  ]\n}}\n";
}

// ── keyness: subcorpus keyword extraction (#40) ────────────────────────

static double safe_ln(double x) { return x > 0 ? std::log(x) : 0.0; }

static void emit_keyness_json(std::ostream& out, const Corpus& corpus, const MatchSet& ms,
                               const GroupCommand& cmd, const ProgramOptions& opts,
                               const MatchSet* ref_ms = nullptr) {
    std::string attr = "lemma";
    if (!cmd.fields.empty()) attr = cmd.fields[0];
    if (!corpus.has_attr(attr)) attr = "form";
    const auto& pa = corpus.attr(attr);
    const auto stop_ids = build_stoplist_ids(pa, opts.coll_stoplist);

    std::unordered_map<LexiconId, size_t> focus_counts;
    size_t focus_size = 0;
    for (const auto& m : ms.matches) {
        auto positions = m.matched_positions();
        for (CorpusPos p : positions) {
            ++focus_counts[pa.id_at(p)];
            ++focus_size;
        }
    }

    if (focus_size == 0) {
        out << "{\"ok\": true, \"operation\": \"keyness\", \"last_command\": \"keyness\", \"result\": {\"rows\": []}}\n";
        return;
    }

    // Reference counts: from ref_ms if provided, else rest of corpus
    std::unordered_map<LexiconId, size_t> ref_counts;
    size_t ref_size = 0;
    if (ref_ms) {
        for (const auto& m : ref_ms->matches) {
            auto positions = m.matched_positions();
            for (CorpusPos p : positions) {
                ++ref_counts[pa.id_at(p)];
                ++ref_size;
            }
        }
    } else {
        // EF-12: under `use` the rest of the subcorpus
        const uint64_t n = stats_corpus_size(corpus, opts.stats.get());
        ref_size = n > focus_size ? static_cast<size_t>(n) - focus_size : 0;
    }
    const StatsFreqs corpus_freqs(corpus, opts.stats.get(), attr);

    double N = static_cast<double>(focus_size + ref_size);

    // Collect all word types
    std::set<LexiconId> all_ids;
    for (const auto& [id, _] : focus_counts) if (!stop_ids.count(id)) all_ids.insert(id);
    if (ref_ms) {
        for (const auto& [id, _] : ref_counts)
            if (!stop_ids.count(id)) all_ids.insert(id);
    }

    struct KE { std::string form; size_t ff; size_t rf; double g2; };
    std::vector<KE> entries;
    for (LexiconId id : all_ids) {
        size_t ffreq = 0;
        auto fit = focus_counts.find(id);
        if (fit != focus_counts.end()) ffreq = fit->second;

        size_t rfreq = 0;
        if (ref_ms) {
            auto rit = ref_counts.find(id);
            if (rit != ref_counts.end()) rfreq = rit->second;
        } else {
            size_t corpus_freq = static_cast<size_t>(corpus_freqs.of(id));
            rfreq = corpus_freq > ffreq ? corpus_freq - ffreq : 0;
        }

        if (ffreq == 0 && rfreq == 0) continue;

        double E1 = static_cast<double>(focus_size) * static_cast<double>(ffreq + rfreq) / N;
        double E2 = static_cast<double>(ref_size) * static_cast<double>(ffreq + rfreq) / N;
        double g2 = 0.0;
        if (ffreq > 0 && E1 > 0) g2 += static_cast<double>(ffreq) * safe_ln(static_cast<double>(ffreq) / E1);
        if (rfreq > 0 && E2 > 0) g2 += static_cast<double>(rfreq) * safe_ln(static_cast<double>(rfreq) / E2);
        g2 *= 2.0;
        if (static_cast<double>(ffreq) < E1) g2 = -g2;
        entries.push_back({std::string(pa.lexicon().get(id)), ffreq, rfreq, g2});
    }

    std::sort(entries.begin(), entries.end(), [](const KE& a, const KE& b) {
        if (a.g2 != b.g2) return a.g2 > b.g2;
        if (a.ff != b.ff) return a.ff > b.ff;
        return a.form < b.form;
    });

    // both sides: the focus's keywords and the reference's (keyness_select.h)
    {
        const auto keep = keyness_rows_to_show(entries, opts.coll_max_items,
                                               [](const KE& e) { return e.g2; });
        std::vector<KE> shown;
        shown.reserve(keep.size());
        for (size_t i : keep) shown.push_back(std::move(entries[i]));
        entries = std::move(shown);
    }
    size_t show = entries.size();

    out << "{\"ok\": true, \"operation\": \"keyness\", \"last_command\": \"keyness\", \"result\": {\n";
    out << "  \"attribute\": " << jstr(attr) << ",\n";
    out << "  \"focus_size\": " << focus_size << ",\n";
    out << "  \"ref_size\": " << ref_size << ",\n";
    out << "  \"corpus_size\": " << stats_corpus_size(corpus, opts.stats.get()) << ",\n";
    out << "  \"stoplist\": " << opts.coll_stoplist << ",\n";
    out << "  \"rows\": [\n";
    for (size_t i = 0; i < show; ++i) {
        if (i > 0) out << ",\n";
        out << "    {\"word\": " << jstr(entries[i].form)
            << ", \"focus_freq\": " << entries[i].ff
            << ", \"ref_freq\": " << entries[i].rf
            << ", \"keyness\": " << std::fixed << std::setprecision(2) << entries[i].g2
            << ", \"effect\": " << jstr(entries[i].g2 >= 0 ? "+" : "-")
            << "}";
    }
    out << "\n  ]\n}}\n";
}

static QueryOptions query_options_of(const ProgramOptions& opts) {
    QueryOptions qopts;
    qopts.limit = opts.limit; qopts.offset = opts.offset; qopts.max_total = opts.max_total;
    qopts.context = opts.context; qopts.total = opts.total; qopts.attrs = opts.attrs;
    qopts.sentence = opts.sentence; qopts.fragment = opts.fragment; qopts.region_xml = opts.region_xml; qopts.region_xml_tag = opts.region_xml_tag; qopts.group_by_source = opts.group_by_source;
    qopts.default_attr = opts.default_attr; qopts.kwic_view = opts.kwic_view;
    return qopts;
}

static void emit_query_json(std::ostream& out, const Corpus& corpus, const std::string& query_text,
                            const MatchSet& ms, const ProgramOptions& opts, double elapsed_ms) {
    out << to_query_result_json(corpus, query_text, ms, query_options_of(opts), elapsed_ms);
}

static void emit_show_values_json(std::ostream& out, const Corpus& corpus, const std::string& attr_name,
                                  size_t group_limit) {
    std::string json = to_values_json(corpus, attr_name, group_limit);
    if (json.empty())
        out << "{\"ok\": false, \"error\": \"Unknown attribute: " << attr_name << "\"}\n";
    else
        out << json;
}

static void emit_show_regions_type_json(std::ostream& out, const Corpus& corpus,
                                        const std::string& type_name, size_t group_limit) {
    std::string json = to_regions_json(corpus, type_name, group_limit);
    if (json.empty())
        out << "{\"ok\": false, \"error\": \"Unknown structure type: " << type_name << "\"}\n";
    else
        out << json;
}

static void emit_show_regions_json(std::ostream& out, const Corpus& corpus) {
    out << "{\n  \"ok\": true,\n  \"operation\": \"show_regions\",\n";
    out << "  \"result\": {\n    \"structures\": [";
    const auto& s_names = corpus.structure_names();
    for (size_t i = 0; i < s_names.size(); ++i) {
        if (i > 0) out << ", ";
        const auto& sa = corpus.structure(s_names[i]);
        out << "{\"name\": " << jstr(s_names[i]) << ", \"regions\": " << sa.region_count()
            << ", \"has_values\": " << (sa.has_values() ? "true" : "false") << ", \"attrs\": [";
        const auto& ra = sa.region_attr_names();
        for (size_t j = 0; j < ra.size(); ++j) { if (j > 0) out << ", "; out << jstr(ra[j]); }
        out << "]}";
    }
    out << "],\n    \"region_attrs\": [";
    const auto& ra_all = corpus.region_attr_names();
    for (size_t i = 0; i < ra_all.size(); ++i) { if (i > 0) out << ", "; out << jstr(ra_all[i]); }
    out << "]\n  }\n}\n";
}

static void emit_show_attrs_json(std::ostream& out, const Corpus& corpus) {
    out << "{\"ok\": true, \"operation\": \"show_attrs\", \"result\": [";
    const auto& names = corpus.attr_names();
    for (size_t i = 0; i < names.size(); ++i) {
        if (i > 0) out << ", ";
        out << "{\"name\": " << jstr(names[i]) << ", \"vocab\": " << corpus.attr(names[i]).lexicon().size() << "}";
    }
    out << "]}\n";
}

static void emit_show_info_json(std::ostream& out, const Corpus& corpus) {
    out << to_info_json(corpus);
}

static void emit_show_named_json(std::ostream& out, const ProgramSession& ps) {
    out << "{\"ok\": true, \"operation\": \"show_named\", \"result\": [";
    size_t idx = 0;
    for (const HitSetInfo& i : ps.list()) {
        if (idx++ > 0) out << ", ";
        const size_t n = i.materialised ? i.hits : (i.total_known ? i.total : 0);
        out << "{\"name\": " << jstr(i.name) << ", \"matches\": " << n
            << ", \"materialised\": " << (i.materialised ? "true" : "false")
            << ", \"total_known\": " << (i.total_known ? "true" : "false") << "}";
    }
    out << "]}\n";
}

// ── Main dispatch ───────────────────────────────────────────────────────

namespace {

/// EF-12: the subcorpora a program piece runs under.
struct PieceContext {
    AppliedSubcorpusPtr use;              // the session's `use`, or the request's subcorpus in mode use
    AppliedSubcorpusPtr request_within;   // the request's subcorpus in mode within
    SubcorpusResolveOptions ro;           // names: the session's subcorpora and hit sets
    AppliedSubcorpusPtr reported;         // what the answer of the last statement reports
};

}  // namespace

// The statements of a program without subcorpus statements (see run_program_json).
static std::string run_program_piece(Corpus& corpus, ProgramSession& ps, const std::string& cql,
                                     ProgramOptions& opts, PieceContext& ctx) {
    auto& S = *ps.impl_;

    auto prog = std::make_shared<Program>(parse_in_dialect(cql, opts.dialect, ParserOptions{opts.strict_quoted_strings, opts.default_attr}, &corpus));
    const unsigned threads = std::max(1u, opts.threads);

    QueryExecutor executor(corpus);
    executor.set_include_empty_alignment_values(opts.allow_empty_alignment);
    if (opts.progress) executor.set_progress(opts.progress);
    std::ostringstream out;

    // `q; count by f` computes the counts while the query runs (aggregation
    // sink): that result serves only the command right after its query; the
    // stored hit set keeps no hits (a later command re-derives them).
    std::optional<MatchSet> immediate;
    size_t immediate_si = 0;
    // names whose set the session already held with the same recipe (reused, not run again)
    std::vector<std::string> reused;

    // P6.4: a command's cached result: the set's recipe and sort steps, the
    // command as written and the options its output depends on
    auto command_key = [&](const HitSet& h, const Statement& cst, bool dcoll_fallback) -> std::string {
        if (!S.cache || h.recipe.empty() || cst.source.empty() || !h.only_sorted()) return {};
        const GroupCommand& c = cst.command;
        switch (c.type) {
            case CommandType::COUNT: case CommandType::GROUP: case CommandType::COLL:
            case CommandType::DCOLL: case CommandType::TABULATE: case CommandType::SIZE:
                break;
            case CommandType::FREQ:
                if (c.freq_query_names.size() >= 2) return {};
                break;
            default:
                return {};
        }
        std::string o;
        for (size_t v : {opts.limit, opts.offset, opts.max_total, opts.group_limit, opts.child_limit, opts.coll_min_freq,
                         opts.coll_max_items, opts.coll_stoplist, opts.max_count_hits})
            o += std::to_string(v) + ",";
        o += std::to_string(opts.context) + "," + std::to_string(opts.coll_left) + "," + std::to_string(opts.coll_right)
             + (opts.total ? ",t" : ",-") + (opts.sentence ? ",s" : ",-") + (opts.fragment ? ",f" : ",-") + (opts.region_xml ? ",x" + opts.region_xml_tag : ",-") + (opts.group_by_source ? ",g" : ",-");
        for (const auto& m : opts.coll_measures) o += "," + m;
        o += std::string(",b=") + dcoll_baseline_name(opts.dcoll_baseline);
        if (opts.coll_count_hits) o += ",per-hit";
        o += "|";
        for (const auto& a : opts.attrs) o += a + ",";
        return cache_key({"cmd/1", h.recipe, sorts_key(h.sorts), cst.source, dcoll_fallback ? "rel" : "-", o});
    };

    for (size_t si = 0; si < prog->size(); ++si) {
        auto& stmt = (*prog)[si];
        bool next_is_command = (si + 1 < prog->size() && (*prog)[si + 1].has_command);

        ctx.reported = nullptr;
        // EF-12: `use` / `within NAME` / the request's subcorpus restrict the query
        SubcorpusStatsPtr sc_stats;
        if (stmt.has_query) sc_stats = restrict_statement(corpus, stmt, ctx.use, ctx.request_within, ctx.ro);
        if (stmt.has_query) {
            immediate.reset();
            // Persistent names: `:: eng.s_tuid = nld.s_tuid` with `eng` bound by an
            // earlier statement (or request of this session) → a condition on `nld`
            // (labels of earlier statements: the hits depend on the session, no cache)
            const bool external_labels = !stmt.query.global_alignment_filters.empty();
            if (!stmt.is_parallel && !stmt.query.global_alignment_filters.empty()) {
                executor.bind_external_alignment(stmt.query, [&](const std::string& label)
                        -> std::optional<QueryExecutor::LabelBinding> {
                    auto it = S.labels.find(label);
                    if (it == S.labels.end()) return std::nullopt;
                    // the session's set if it still has it (its kept hits), else a
                    // temporary one from the recipe; either way the session's size
                    // limit and admission apply
                    HitSetPtr live = it->second.live.lock();
                    HitSetPtr src = live;
                    if (!src) {
                        src = std::make_shared<HitSet>(*it->second.recipe);
                    }
                    materialise(corpus, *src, label, S, threads, opts.progress);
                    std::optional<MatchSet> tmp;
                    const MatchSet& all = src->full_view(tmp);
                    auto ms = tmp ? std::make_shared<MatchSet>(std::move(*tmp)) : std::make_shared<MatchSet>(all);
                    return QueryExecutor::LabelBinding{ms, src->nm};
                });
            }
            auto hs = std::make_shared<HitSet>();
            hs->prog = prog;
            hs->stmt = si;
            hs->display = cql;
            hs->allow_empty_alignment = opts.allow_empty_alignment;
            hs->recipe = recipe_of(stmt, opts.strict_quoted_strings, opts.allow_empty_alignment, external_labels);
            hs->sc_stats = sc_stats;
            if (sc_stats && !hs->recipe.empty()) hs->recipe += "\x1fsubcorpus=" + sc_stats->cache_key();
            if (!opts.default_attr.empty() && !hs->recipe.empty()) hs->recipe += "\x1f" "default_attr=" + opts.default_attr;
            ctx.reported = sc_stats ? sc_stats->reported : nullptr;
            hs->nm = stmt.is_parallel ? build_name_map(stmt.query)
                                      : QueryExecutor::build_name_map_for_stripped_query(stmt.query);
            hs->tnm = stmt.is_parallel ? build_name_map(stmt.target_query) : NameIndexMap{};

            // `A = q` again with the same query (same recipe): the session's set serves again —
            // with the hits it keeps, or its recipe when its hits were dropped — instead of a new
            // run. Not for the last statement (its page is the answer), nor a sorted set (`A = q`
            // starts unsorted), nor a recipe that depends on the session.
            if (!stmt.name.empty() && stmt.name != "Last" && !hs->recipe.empty() && si + 1 < prog->size()) {
                HitSetPtr prev = S.find(stmt.name);
                // (nor a set changed in place: sorted, filtered, shuffled, sampled)
                if (prev && prev->recipe == hs->recipe && prev->steps.empty() && !prev->parallel()) {
                    S.bind(stmt.name, prev);
                    reused.push_back(stmt.name);
                    goto statement_command;
                }
            }

            const std::vector<std::string>* aggregate_by = nullptr;
            if (next_is_command && !stmt.is_parallel) {
                const GroupCommand& ncmd = (*prog)[si + 1].command;
                if (!ncmd.fields.empty() && !fields_have_options(ncmd.fields)
                    && (ncmd.type == CommandType::COUNT || ncmd.type == CommandType::GROUP
                        || ncmd.type == CommandType::FREQ)
                    && aggregate_command_targets_stmt(stmt, ncmd))
                    aggregate_by = &ncmd.fields;
            }

            // P6.4: the command's result is cached: nothing to count now
            if (aggregate_by && S.cache) {
                const std::string nk = command_key(*hs, (*prog)[si + 1], false);
                if (!nk.empty() && S.cache->get(nk)) aggregate_by = nullptr;
            }
            if (aggregate_by) {
                // counted while the query runs; no hits kept
                check_count_limit(corpus, *hs, stmt.name.empty() ? "Last" : stmt.name, opts.max_count_hits,
                                  threads, opts.progress);
                MatchSet res = executor.execute(stmt.query, 0, true, 0, 0, 0, threads, aggregate_by);
                if (res.aggregate_buckets) hs->know_total(res.aggregate_buckets->total_hits, true);
                else if (res.total_exact) hs->know_total(res.total_count, true);
                immediate = std::move(res);
                immediate_si = si;
            } else if (!next_is_command) {
                // the page (a named query also gets its total); the hits are
                // materialised only when a command needs them all
                const bool count_t = opts.total || !stmt.name.empty();
                const size_t max_total_cap = (opts.total && opts.max_total > 0) ? opts.max_total : 0;
                const size_t max_m = opts.offset + opts.limit;
                auto t0 = std::chrono::high_resolution_clock::now();
                MatchSet res = stmt.is_parallel
                    ? executor.execute_parallel(stmt.query, stmt.target_query, max_m, count_t)
                    : query_page_of(corpus, executor, *hs, max_m, count_t, max_total_cap, threads, S.cache);
                auto t1 = std::chrono::high_resolution_clock::now();
                double query_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
                const size_t n = stmt.is_parallel ? res.parallel_matches.size() : res.matches.size();
                if (count_t && res.total_exact) hs->know_total(res.total_count, true);
                out.str(""); out.clear();
                emit_query_json(out, corpus, cql, res, opts, query_ms);
                if (count_t && res.total_exact && n == res.total_count && max_m > 0)
                    hs->keep(std::move(res));   // the page held every hit
            }
            // else: the next command materialises the set (materialise: size
            // limit, admission) or counts it
            S.bind(stmt.name, hs);
        }
    statement_command:

        if (stmt.has_command) {
            // Commands that don't need a MatchSet
            if (stmt.command.type == CommandType::DROP) {
                if (stmt.command.query_name == "all") { S.sets.clear(); S.subcorpora.defs.clear(); }
                else { S.sets.erase(stmt.command.query_name); S.subcorpora.defs.erase(stmt.command.query_name); }
                out.str(""); out.clear();
                out << "{\"ok\": true, \"operation\": \"drop\"}\n";
                continue;
            }
            if (stmt.command.type == CommandType::SHOW_NAMED) {
                out.str(""); out.clear(); emit_show_named_json(out, ps); continue;
            }
            if (stmt.command.type == CommandType::SHOW_ATTRS) {
                out.str(""); out.clear(); emit_show_attrs_json(out, corpus); continue;
            }
            if (stmt.command.type == CommandType::SHOW_REGIONS) {
                out.str(""); out.clear();
                if (!stmt.command.query_name.empty())
                    emit_show_regions_type_json(out, corpus, stmt.command.query_name, opts.group_limit);
                else
                    emit_show_regions_json(out, corpus);
                continue;
            }
            if (stmt.command.type == CommandType::SHOW_VALUES) {
                out.str(""); out.clear();
                emit_show_values_json(out, corpus, stmt.command.query_name, opts.group_limit);
                continue;
            }
            if (stmt.command.type == CommandType::SHOW_INFO) {
                ctx.reported = ctx.use;   // EF-12: the corpus is the subcorpus
                out.str(""); out.clear(); emit_show_info_json(out, corpus); continue;
            }
            if (stmt.command.type == CommandType::SET) {
                const std::string& name = stmt.command.set_name;
                const std::string& val  = stmt.command.set_value;
                auto split_csv = [](const std::string& s) -> std::vector<std::string> {
                    std::vector<std::string> r;
                    std::string cur;
                    for (char c : s) {
                        if (c == ',' || c == ' ') { if (!cur.empty()) { r.push_back(cur); cur.clear(); } }
                        else cur += c;
                    }
                    if (!cur.empty()) r.push_back(cur);
                    return r;
                };
                auto to_size = [&](size_t& t) { try { t = std::stoull(val); } catch (...) {} };
                auto to_int = [&](int& t) { try { t = std::stoi(val); } catch (...) {} };

                if (name == "limit")          to_size(opts.limit);
                else if (name == "offset")    to_size(opts.offset);
                else if (name == "context")   to_int(opts.context);
                else if (name == "left")      to_int(opts.coll_left);
                else if (name == "right")     to_int(opts.coll_right);
                else if (name == "window")    { to_int(opts.coll_left); opts.coll_right = opts.coll_left; opts.context = opts.coll_left; }
                else if (name == "max-total" || name == "max_total")  to_size(opts.max_total);
                else if (name == "max-items" || name == "max_items")  to_size(opts.coll_max_items);
                else if (name == "min-freq" || name == "min_freq")    to_size(opts.coll_min_freq);
                else if (name == "stoplist") to_size(opts.coll_stoplist);
                else if (name == "coll-count" || name == "coll_count") {
                    if (val != "hits" && val != "occurrences") {
                        out.str(""); out.clear();
                        out << "{\"ok\": false, \"error\": "
                            << jstr("coll-count is hits or occurrences, not '" + val + "'") << "}\n";
                        continue;
                    }
                    opts.coll_count_hits = val == "hits";
                }
                else if (name == "group-limit" || name == "group_limit") to_size(opts.group_limit);
                else if (name == "child-limit" || name == "child_limit") to_size(opts.child_limit);
                else if (name == "measures")  opts.coll_measures = split_csv(val);
                else if (name == "dcoll-baseline" || name == "dcoll_baseline") {
                    if (!parse_dcoll_baseline(val, opts.dcoll_baseline)) {
                        out.str(""); out.clear();
                        out << "{\"ok\": false, \"error\": "
                            << jstr("dcoll-baseline is relation or corpus, not '" + val + "'") << "}\n";
                        continue;
                    }
                }
                else if (name == "attrs") {
                    if (val == "all" || val == "*" || val.empty()) opts.attrs.clear();
                    else opts.attrs = split_csv(val);
                }
                else if (name == "total")     opts.total = (val == "true" || val == "1" || val == "on");

                out.str(""); out.clear();
                out << "{\"ok\": true, \"operation\": \"set\", \"setting\": "
                    << jstr(name) << ", \"value\": " << jstr(val) << "}\n";
                continue;
            }
            if (stmt.command.type == CommandType::SHOW_SETTINGS) {
                auto join = [](const std::vector<std::string>& v) {
                    std::string r;
                    for (size_t i = 0; i < v.size(); ++i) { if (i > 0) r += ","; r += v[i]; }
                    return r.empty() ? "(all)" : r;
                };
                out.str(""); out.clear();
                out << "{\"ok\": true, \"operation\": \"show_settings\", \"result\": {\n";
                out << "  \"limit\": " << opts.limit << ",\n";
                out << "  \"offset\": " << opts.offset << ",\n";
                out << "  \"context\": " << opts.context << ",\n";
                out << "  \"left\": " << opts.coll_left << ",\n";
                out << "  \"right\": " << opts.coll_right << ",\n";
                out << "  \"max_total\": " << opts.max_total << ",\n";
                out << "  \"max_items\": " << opts.coll_max_items << ",\n";
                out << "  \"min_freq\": " << opts.coll_min_freq << ",\n";
                out << "  \"stoplist\": " << opts.coll_stoplist << ",\n";
                out << "  \"coll_count\": " << jstr(opts.coll_count_hits ? "hits" : "occurrences") << ",\n";
                out << "  \"group_limit\": " << opts.group_limit << ",\n";
                out << "  \"child_limit\": " << opts.child_limit << ",\n";
                out << "  \"total\": " << (opts.total ? "true" : "false") << ",\n";
                out << "  \"dcoll_baseline\": " << jstr(dcoll_baseline_name(opts.dcoll_baseline)) << ",\n";
                out << "  \"measures\": " << jstr(join(opts.coll_measures.empty()
                    ? std::vector<std::string>{"logdice"} : opts.coll_measures)) << ",\n";
                out << "  \"attrs\": " << jstr(join(opts.attrs)) << "\n";
                out << "}}\n";
                continue;
            }
            if (stmt.command.type == CommandType::SIZE && stmt.command.query_name.empty() && !S.find("Last")) {
                ctx.reported = ctx.use;
                out.str(""); out.clear(); emit_show_info_json(out, corpus); continue;
            }

            // Commands on a hit set: the aggregated result of the query just before
            // (built for this command), else the named set (unknown name → Last).
            const bool use_immediate = immediate && immediate_si + 1 == si;
            const std::string& qn = stmt.command.query_name;
            HitSetPtr hs = qn.empty() ? nullptr : S.find(qn);
            // `dcoll obj by lemma` parses `obj` as a set name; not a set → the relation
            // (as the CLI does)
            std::optional<GroupCommand> dcoll_cmd;
            if (stmt.command.type == CommandType::DCOLL && stmt.command.relations.empty()
                && !qn.empty() && !hs) {
                dcoll_cmd = stmt.command;
                dcoll_cmd->relations.push_back(qn);
                dcoll_cmd->query_name.clear();
            }
            std::string set_name = qn;
            if (!hs) { hs = S.find("Last"); set_name = "Last"; }
            if (!hs) {
                out.str(""); out.clear();
                out << "{\"ok\": false, \"error\": \"No query to operate on\"}\n";
                continue;
            }
            hs->touch();
            opts.stats = hs->sc_stats;   // EF-12: N, frequencies and collocates of its subcorpus
            ctx.reported = hs->sc_stats ? hs->sc_stats->reported : nullptr;
            const std::string ckey = command_key(*hs, stmt, dcoll_cmd.has_value());
            if (!ckey.empty()) {
                if (auto e = S.cache->get(ckey)) {
                    out.str(""); out.clear();
                    out << e->json;
                    if (use_immediate) immediate.reset();
                    continue;
                }
            }
            std::optional<MatchSet> expanded;   // a compact set's hits as Match objects, for this command
            auto full = [&]() -> const MatchSet& {
                materialise(corpus, *hs, set_name, S, threads, opts.progress);
                return hs->full_view(expanded);
            };
            // what `count / freq … by` counts over: the immediate aggregation, the
            // materialised hits, or an aggregation run now
            std::optional<MatchSet> agg_now;
            // (the sink also for a materialised set: it runs partitioned (P4.1) and
            // reads ids, faster than grouping a million Match objects; order-free)
            auto counting = [&]() -> const MatchSet& {
                if (use_immediate) return *immediate;
                // fields with options (`form on match[-1]..match[-1]`) are keyed hit by hit
                if (hs->parallel() || stmt.command.fields.empty() || hs->hits_changed()
                    || fields_have_options(stmt.command.fields))
                    return full();
                agg_now = aggregate(corpus, *hs, stmt.command.fields, threads, opts.progress);
                return *agg_now;
            };
            const NameIndexMap& nm_to_use = hs->nm;
            const NameIndexMap* nm_tgt_parallel = hs->parallel() ? &hs->tnm : nullptr;
            // `count / freq … by` on aligned pairs: the pairs as single hits (merge_parallel_pairs)
            std::optional<MatchSet> pairs;
            NameIndexMap pairs_nm;
            auto counted = [&]() -> const MatchSet& {
                const MatchSet& m = counting();
                if (!nm_tgt_parallel || m.parallel_matches.empty()) return m;
                pairs = merge_parallel_pairs(m, nm_to_use, *nm_tgt_parallel, pairs_nm);
                return *pairs;
            };
            auto counted_nm = [&]() -> const NameIndexMap& { return pairs ? pairs_nm : nm_to_use; };
            // (`size` and `cat` need no more hits than they show: no bound)
            if (opts.max_count_hits && !use_immediate && stmt.command.type != CommandType::SIZE
                && stmt.command.type != CommandType::CAT) {
                check_count_limit(corpus, *hs, set_name, opts.max_count_hits, threads, opts.progress);
                for (const std::string& fqn : stmt.command.freq_query_names)
                    if (HitSetPtr f = S.find(fqn))
                        check_count_limit(corpus, *f, fqn, opts.max_count_hits, threads, opts.progress);
                if (!stmt.command.ref_query_name.empty())
                    if (HitSetPtr r = S.find(stmt.command.ref_query_name))
                        check_count_limit(corpus, *r, stmt.command.ref_query_name, opts.max_count_hits,
                                          threads, opts.progress);
            }

            out.str(""); out.clear();
            switch (stmt.command.type) {
                case CommandType::COUNT:
                case CommandType::GROUP:
                {
                    const MatchSet& cm = counted();
                    emit_count_json(out, corpus, cm, stmt.command, counted_nm(), opts.group_limit, opts.child_limit);
                }
                    break;
                case CommandType::STATS:
                    emit_stats_json(out, corpus, full(), stmt.command, nm_to_use);
                    break;
                case CommandType::FREQ:
                    if (stmt.command.freq_query_names.size() >= 2) {
                        std::vector<FreqSrc> srcs;
                        std::vector<HitSetPtr> keep;
                        std::vector<std::unique_ptr<std::optional<MatchSet>>> tmps;
                        std::string missing;
                        for (const std::string& fqn : stmt.command.freq_query_names) {
                            HitSetPtr f = S.find(fqn);
                            if (!f) { missing = fqn; break; }
                            materialise(corpus, *f, fqn, S, threads, opts.progress);
                            keep.push_back(f);
                            tmps.push_back(std::make_unique<std::optional<MatchSet>>());
                            srcs.push_back({fqn, &f->full_view(*tmps.back()), &f->nm});
                        }
                        if (!missing.empty())
                            out << "{\"ok\": false, \"error\": " << jstr("Unknown named query: " + missing) << "}\n";
                        else
                            emit_freq_compare_json(out, corpus, srcs, stmt.command, opts);
                    } else {
                        const std::string source_query_name = !qn.empty() ? qn : "Last";
                        const MatchSet& cm = counted();
                        emit_freq_json(out, corpus, cm, stmt.command, opts, counted_nm(), source_query_name);
                    }
                    break;
                case CommandType::CAT: {
                    // a page of the set in its current order (sorted sets: the sorted order), as
                    // /query "from" gives it: one behaviour, two ways in
                    QueryOptions qo = query_options_of(opts);
                    qo.threads = threads;
                    apply_cat_window(stmt.command, qo.offset, qo.limit);
                    out << ps.page_json(corpus, set_name, qo, opts.progress);
                    break;
                }
                case CommandType::SIZE: {
                    size_t n = 0;
                    if (use_immediate && immediate->aggregate_buckets) n = immediate->aggregate_buckets->total_hits;
                    else n = set_total_count(corpus, *hs, threads, opts.progress);
                    out << "{\"ok\": true, \"operation\": \"size\", \"last_command\": \"size\", \"result\": "
                        << n << "}\n";
                    break;
                }
                case CommandType::ARF: {
                    // Manatee's ARF (finlib/fsstat.cc compute_ARF): the hits' starts in corpus order,
                    // distances against the corpus size / hits, the first and last cyclic
                    std::vector<CorpusPos> begs;
                    for (const Match& m : full().matches) begs.push_back(m.first_pos());
                    std::sort(begs.begin(), begs.end());
                    const double size = static_cast<double>(corpus.size());
                    double arf = 0.0;
                    if (!begs.empty()) {
                        const double v = size / static_cast<double>(begs.size());
                        for (size_t i = 1; i < begs.size(); ++i) {
                            const double d = static_cast<double>(begs[i] - begs[i - 1]);
                            arf += d < v ? d / v : 1.0;
                        }
                        const double first = static_cast<double>(begs.front()) + size - static_cast<double>(begs.back());
                        arf += first < v ? first / v : 1.0;
                    }
                    char buf[64];
                    std::snprintf(buf, sizeof buf, "%.17g", arf);
                    std::string num = buf;
                    if (num.find_first_of(".eEn") == std::string::npos) num += ".0";   // always a JSON real
                    out << "{\"ok\": true, \"operation\": \"arf\", \"last_command\": \"arf\", \"result\": " << num << "}\n";
                    break;
                }
                case CommandType::TABULATE: {
                    const GroupCommand& tc = stmt.command;
                    const size_t tab_to = tc.tabulate_limit > SIZE_MAX - tc.tabulate_offset
                        ? SIZE_MAX : tc.tabulate_offset + tc.tabulate_limit;
                    std::optional<MatchSet> sorted_rows;
                    if (!hs->materialised && hs->sort_index)
                        sorted_rows = sorted_page_of(corpus, *hs, tc.tabulate_offset, tab_to, opts.progress, S.cache);
                    if (sorted_rows) {
                        emit_tabulate_json(out, corpus, *sorted_rows, tc, nm_to_use,
                                           std::min(tc.tabulate_offset, sorted_rows->total_count));
                    } else if (!hs->materialised && hs->steps.empty() && !hs->parallel()) {
                        // unsorted and not kept: only the rows asked for (and the total),
                        // as a /query page
                        const GroupCommand& t = stmt.command;
                        const size_t upto = t.tabulate_limit > SIZE_MAX - t.tabulate_offset
                            ? 0 : std::max<size_t>(1, t.tabulate_offset + t.tabulate_limit);
                        QueryExecutor ex(corpus);
                        setup_executor(ex, *hs, opts.progress);
                        MatchSet page = ex.execute(hs->st().query, upto, true, 0, 0, 0, std::max(1u, threads));
                        if (page.total_exact) hs->know_total(page.total_count, true);
                        emit_tabulate_json(out, corpus, page, stmt.command, nm_to_use);
                    } else if (nm_tgt_parallel && !full().parallel_matches.empty()) {
                        // aligned pairs: one row per pair, the target's names after the source's
                        emit_tabulate_json(out, corpus, counted(), stmt.command, counted_nm());
                    } else {
                        emit_tabulate_json(out, corpus, full(), stmt.command, nm_to_use);
                    }
                    break;
                }
                case CommandType::DESCRIBE:
                    emit_describe_json(out, corpus, full(), stmt.command, nm_to_use);
                    break;
                case CommandType::RAW:
                    emit_raw_json(out, corpus, full());
                    break;
                case CommandType::COLL:
                    if (!sink_coll_json(out, corpus, *hs, stmt.command, opts, opts.progress))
                        emit_coll_json(out, corpus, full(), stmt.command, opts, nm_to_use, nm_tgt_parallel);
                    break;
                case CommandType::DCOLL: {
                    const GroupCommand& dc = dcoll_cmd ? *dcoll_cmd : stmt.command;
                    if (!sink_coll_json(out, corpus, *hs, dc, opts, opts.progress))
                        emit_dcoll_json(out, corpus, full(), dc, nm_to_use, nm_tgt_parallel, opts);
                    break;
                }
                case CommandType::KEYNESS: {
                    const MatchSet* ref_ms = nullptr;
                    HitSetPtr ref;
                    std::optional<MatchSet> ref_tmp;
                    if (!stmt.command.ref_query_name.empty()) {
                        ref = S.find(stmt.command.ref_query_name);
                        if (!ref) {
                            out << "{\"ok\": false, \"error\": \"Unknown reference query: "
                                << stmt.command.ref_query_name << "\"}\n";
                            break;
                        }
                        materialise(corpus, *ref, stmt.command.ref_query_name, S, threads, opts.progress);
                        ref_ms = &ref->full_view(ref_tmp);
                    }
                    emit_keyness_json(out, corpus, full(), stmt.command, opts, ref_ms);
                    break;
                }
                case CommandType::SORT: {
                    // P7.10: the first sort of a set that is not kept: per sort key, no hits
                    try {
                        if (sort_lazily(corpus, *hs, stmt.command.fields, opts.progress, S.cache)) {
                            const QueryOptions qo = query_options_of(opts);
                            const size_t to = qo.limit > SIZE_MAX - qo.offset ? SIZE_MAX : qo.offset + qo.limit;
                            if (auto page = sorted_page_of(corpus, *hs, qo.offset, to, opts.progress, S.cache)) {
                                out << to_query_result_json(corpus, "(sorted)", *page, qo, 0.0, {},
                                                            std::min(qo.offset, page->total_count));
                                break;
                            }
                            // the page run did not fit the index: sort the kept hits below
                            hs->sort_index.reset();
                            hs->sorts.pop_back();
                            hs->steps.pop_back();
                        }
                    } catch (const std::exception& e) {
                        out << "{\"ok\": false, \"error\": " << jstr(e.what()) << "}\n";
                        break;
                    }
                    hs->sort_index.reset();   // a second sort: of the kept hits
                    materialise(corpus, *hs, set_name, S, threads, opts.progress);
                    try {
                        if (!stmt.command.fields.empty()) {   // P7.7: one key per hit
                            hs->sort_by(corpus, stmt.command.fields);
                            hs->sorts.push_back(stmt.command.fields);
                            HitStep step;
                            step.fields = stmt.command.fields;
                            hs->steps.push_back(std::move(step));
                        }
                        const std::string saved = hs->display;
                        hs->display = "(sorted)";
                        out << hs->page(corpus, query_options_of(opts), {});
                        hs->display = saved;
                    } catch (const std::exception& e) {
                        out << "{\"ok\": false, \"error\": " << jstr(e.what()) << "}\n";
                    }
                    break;
                }
                case CommandType::FILTER:
                case CommandType::SHUFFLE:
                case CommandType::SAMPLE: {
                    // in place, as `sort`: the set's hits kept, the step applied and recorded
                    // (replayed when the hits are built again); the answer is the set's page
                    const GroupCommand& c = stmt.command;
                    const char* what = c.type == CommandType::FILTER ? "filter"
                                     : c.type == CommandType::SHUFFLE ? "shuffle" : "sample";
                    try {
                        if (hs->parallel())
                            throw std::runtime_error(std::string(what) + " " + set_name
                                                     + ": works on the hits of one query, not on aligned pairs");
                        HitStep step;
                        step.kind = c.type;
                        if (c.type == CommandType::FILTER) {
                            HitSetPtr f = S.find(c.filter_query);
                            if (!f) throw std::runtime_error("filter " + set_name + " by " + c.filter_query
                                                             + ": there is no query named " + c.filter_query);
                            if (f->parallel())
                                throw std::runtime_error("filter " + set_name + " by " + c.filter_query + ": "
                                                         + c.filter_query + " is a query over aligned pairs");
                            // F in memory (the session's size limit applies to it as to any kept set)
                            materialise(corpus, *f, c.filter_query + " (the filter query of `filter " + set_name
                                                        + " by " + c.filter_query + "`)",
                                        S, threads, opts.progress);
                            std::optional<MatchSet> ftmp;
                            step.spans = std::make_shared<const FilterSpans>(filter_spans_of(f->full_view(ftmp).matches));
                            step.filter = c;
                            step.filter.fields.clear();
                        } else {
                            step.seed = step_seed(c);
                            step.n = c.sample_n;
                        }
                        hs->sort_index.reset();   // a lazy sort: of the kept hits from now on
                        materialise(corpus, *hs, set_name, S, threads, opts.progress);
                        hs->apply(corpus, step);
                        hs->steps.push_back(std::move(step));
                        const std::string saved = hs->display;
                        hs->display = std::string("(") + (c.type == CommandType::FILTER ? "filtered"
                                                          : c.type == CommandType::SHUFFLE ? "shuffled" : "sampled") + ")";
                        out << hs->page(corpus, query_options_of(opts), {});
                        hs->display = saved;
                    } catch (const HitSetTooLarge&) {
                        throw;
                    } catch (const std::exception& e) {
                        out << "{\"ok\": false, \"error\": " << jstr(e.what()) << "}\n";
                    }
                    break;
                }
                default:
                    out << "{\"ok\": true, \"operation\": \"unknown\"}\n";
                    break;
            }
            if (!ckey.empty()) {
                std::string res = out.str();
                if (res.rfind("{\"ok\": true", 0) == 0) {
                    ResultCache::Entry e;
                    e.json = std::move(res);
                    S.cache->put(ckey, std::move(e));
                }
            }
            if (use_immediate) immediate.reset();
        }
    }

    std::string result = out.str();
    if (result.empty())
        result = "{\"ok\": true, \"operation\": \"assign\", \"result\": {}}\n";
    if (!reused.empty()) {
        std::string m = "\"reused\": [";
        for (size_t i = 0; i < reused.size(); ++i) m += (i ? ", " : "") + jstr(reused[i]);
        const size_t brace = result.find('{');
        if (brace != std::string::npos) result.insert(brace + 1, m + "], ");
    }
    // dates read by its date functions: values read the old way, no date, or not giving what was asked
    if (result.find("\"ok\": false") == std::string::npos && result.find("\"ok\":false") == std::string::npos) {
        result = with_result_warnings(std::move(result), date_value_notes(corpus, date_uses(*prog)));
        if (ctx.reported) result = with_subcorpus_member(std::move(result), *ctx.reported);
    }
    return result;
}

// EF-12: the subcorpus statements (`use …;`, `use;`, `NAME = <set expression>;`) are taken
// out of the program (api/program_subcorpora.h); the other statements run in pieces between
// them, under the `use` in effect. The answer is the last statement's.
std::string run_program_json(Corpus& corpus, ProgramSession& ps,
                             const std::string& cql, ProgramOptions opts) {
    auto& S = *ps.impl_;
    PieceContext ctx;
    ctx.ro.progress = opts.progress;
    ctx.ro.lookup = [&ps](const std::string& n) { return ps.subcorpus_definition(n); };
    AppliedSubcorpusPtr request;
    if (opts.subcorpus_request) request = applied_subcorpus(corpus, *opts.subcorpus_request, ctx.ro);
    auto current = [&]() {
        ctx.use = request && request->is_use() ? request : S.subcorpora.use;
        ctx.request_within = request && !request->is_use() ? request : nullptr;
    };
    const std::vector<ProgramPiece> pieces = split_subcorpus_statements(cql);
    if (pieces.empty() || (pieces.size() == 1 && pieces[0].kind == ProgramPiece::Kind::Plain)) {
        current();
        return run_program_piece(corpus, ps, cql, opts, ctx);   // (the program as written)
    }
    std::string result;
    for (const ProgramPiece& piece : pieces) {
        switch (piece.kind) {
            case ProgramPiece::Kind::Plain:
                current();
                result = run_program_piece(corpus, ps, piece.text, opts, ctx);
                break;
            case ProgramPiece::Kind::Define: {
                if (corpus.has_structure(piece.name))
                    throw SubcorpusError("'" + piece.name + "' is a structure of this corpus: choose another name");
                ResolvedSubcorpusPtr sc = resolve_subcorpus(corpus, piece.text, ctx.ro);
                S.subcorpora.defs[piece.name] = piece.text;
                result = "{\"ok\": true, \"operation\": \"subcorpus\", \"name\": " + jstr(piece.name)
                    + ", \"definition\": " + jstr(piece.text) + ", \"tokens\": " + std::to_string(sc->set().tokens())
                    + ", \"ranges\": " + std::to_string(sc->set().runs()) + ", \"encoding\": "
                    + jstr(sc->set().encoding_name()) + ", \"index_id\": " + jstr(sc->index_id()) + "}\n";
                break;
            }
            case ProgramPiece::Kind::Use: {
                auto a = std::make_shared<AppliedSubcorpus>();
                a->name = piece.name;
                a->mode = "use";
                a->sc = resolve_subcorpus(corpus, piece.text, ctx.ro);
                S.subcorpora.use = a;
                result = with_subcorpus_member("{\"ok\": true, \"operation\": \"use\", \"corpus_size\": "
                                               + std::to_string(corpus.size()) + "}\n", *a);
                break;
            }
            case ProgramPiece::Kind::UseReset:
                S.subcorpora.use.reset();
                result = "{\"subcorpus\": null, \"ok\": true, \"operation\": \"use\", \"corpus_size\": "
                    + std::to_string(corpus.size()) + "}\n";
                break;
        }
    }
    return result;
}

} // namespace pando
