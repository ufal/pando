#pragma once

#include "core/dates.h"
#include "core/worker_pool.h"
#include "core/types.h"
#include "query/ast.h"
#include "corpus/corpus.h"
#include <algorithm>
#include <initializer_list>
#include <iterator>
#include <atomic>
#include <vector>
#include <string>
#include <unordered_map>
#include <functional>
#include <memory>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string_view>

#include "index/fold_map.h"
#include "index/fold_index.h"
#include "index/dep_pair_index.h"
#include "index/bitmap_index.h"

#include <mutex>
#include "core/regex_engine.h"

namespace pando {

/// Resolved structural region instance (RG-REG-2): type name + row index in that .rgn table.
struct RegionRef {
    std::string struct_name;
    size_t region_idx = 0;
};

/// An unordered_map that allocates only when something is put in it: most hits
/// have no named regions or subtrees, and a Match is kept per hit (8 bytes each
/// instead of 56). The used subset of the map interface; with nothing in it,
/// begin / end / find return iterators of one shared empty map.
template <class K, class V>
class LazyMap {
    using Map = std::unordered_map<K, V>;
    std::unique_ptr<Map> m_;
    static Map& none() {
        static Map e;
        return e;
    }
    Map& get() {
        if (!m_) m_ = std::make_unique<Map>();
        return *m_;
    }

public:
    using key_type = K;
    using mapped_type = V;
    using value_type = typename Map::value_type;
    using iterator = typename Map::iterator;
    using const_iterator = typename Map::const_iterator;

    LazyMap() = default;
    LazyMap(const LazyMap& o) : m_(o.empty() ? nullptr : std::make_unique<Map>(*o.m_)) {}
    LazyMap& operator=(const LazyMap& o) {
        if (this != &o) m_ = o.empty() ? nullptr : std::make_unique<Map>(*o.m_);
        return *this;
    }
    LazyMap(LazyMap&&) noexcept = default;
    LazyMap& operator=(LazyMap&&) noexcept = default;

    bool empty() const { return !m_ || m_->empty(); }
    size_t size() const { return m_ ? m_->size() : 0; }
    void clear() { m_.reset(); }
    V& operator[](const K& k) { return get()[k]; }
    size_t count(const K& k) const { return m_ ? m_->count(k) : 0; }
    size_t erase(const K& k) { return m_ ? m_->erase(k) : 0; }
    iterator erase(const_iterator it) { return m_->erase(it); }
    template <class... A>
    std::pair<iterator, bool> emplace(A&&... a) { return get().emplace(std::forward<A>(a)...); }
    std::pair<iterator, bool> insert(const value_type& v) { return get().insert(v); }
    iterator find(const K& k) { return m_ ? m_->find(k) : none().end(); }
    const_iterator find(const K& k) const { return m_ ? m_->find(k) : none().cend(); }
    iterator begin() { return m_ ? m_->begin() : none().begin(); }
    iterator end() { return m_ ? m_->end() : none().end(); }
    const_iterator begin() const { return m_ ? m_->cbegin() : none().cbegin(); }
    const_iterator end() const { return m_ ? m_->cend() : none().cend(); }
};

/// Positions of one hit: up to two inline (most queries have one or two tokens),
/// else on the heap — no allocation per hit for those. The used subset of
/// std::vector's interface; converts to std::vector where one is needed.
class PosVec {
public:
    static constexpr uint32_t kInline = 2;

private:
    union {
        CorpusPos in_[kInline];
        CorpusPos* heap_;
    };
    uint32_t size_ = 0, cap_ = kInline;
    bool on_heap() const { return cap_ > kInline; }
    CorpusPos* ptr() { return on_heap() ? heap_ : in_; }
    const CorpusPos* ptr() const { return on_heap() ? heap_ : in_; }
    void grow(size_t need) {
        if (need <= cap_) return;
        const size_t nc = std::max<size_t>(need, size_t{cap_} * 2);
        auto* p = new CorpusPos[nc];
        std::copy(ptr(), ptr() + size_, p);
        if (on_heap()) delete[] heap_;
        heap_ = p;
        cap_ = static_cast<uint32_t>(nc);
    }

    // room for `need` positions, the current ones dropped (assign)
    void fresh(size_t need) {
        size_ = 0;
        if (need <= cap_) return;
        auto* p = new CorpusPos[need];
        if (on_heap()) delete[] heap_;
        heap_ = p;
        cap_ = static_cast<uint32_t>(need);
    }

public:
    using value_type = CorpusPos;
    using size_type = size_t;
    using iterator = CorpusPos*;
    using const_iterator = const CorpusPos*;

    PosVec() {}
    PosVec(std::initializer_list<CorpusPos> il) { assign(il.begin(), il.end()); }
    PosVec(size_t n, CorpusPos v) { assign(n, v); }
    template <class It, class = decltype(*std::declval<It>())>
    PosVec(It b, It e) { assign(b, e); }
    PosVec(const std::vector<CorpusPos>& v) { assign(v.begin(), v.end()); }
    PosVec(const PosVec& o) { assign(o.begin(), o.end()); }
    PosVec(PosVec&& o) noexcept { steal(o); }
    PosVec& operator=(const PosVec& o) {
        if (this != &o) assign(o.begin(), o.end());
        return *this;
    }
    PosVec& operator=(PosVec&& o) noexcept {
        if (this != &o) {
            if (on_heap()) delete[] heap_;
            cap_ = kInline;
            size_ = 0;
            steal(o);
        }
        return *this;
    }
    PosVec& operator=(std::initializer_list<CorpusPos> il) {
        assign(il.begin(), il.end());
        return *this;
    }
    PosVec& operator=(const std::vector<CorpusPos>& v) {
        assign(v.begin(), v.end());
        return *this;
    }
    ~PosVec() {
        if (on_heap()) delete[] heap_;
    }
    operator std::vector<CorpusPos>() const { return std::vector<CorpusPos>(begin(), end()); }

    template <class It, class = decltype(*std::declval<It>())>
    void assign(It b, It e) {
        const size_t n = static_cast<size_t>(std::distance(b, e));
        fresh(n);
        std::copy(b, e, ptr());
        size_ = static_cast<uint32_t>(n);
    }
    void assign(size_t n, CorpusPos v) {
        fresh(n);
        std::fill(ptr(), ptr() + n, v);
        size_ = static_cast<uint32_t>(n);
    }
    size_t size() const { return size_; }
    bool empty() const { return size_ == 0; }
    size_t capacity() const { return cap_; }
    /// bytes on the heap (0 while the positions are inline)
    size_t heap_bytes() const { return on_heap() ? size_t{cap_} * sizeof(CorpusPos) : 0; }
    void reserve(size_t n) { grow(n); }
    void clear() { size_ = 0; }
    void resize(size_t n, CorpusPos v = 0) {
        grow(n);
        for (size_t i = size_; i < n; ++i) ptr()[i] = v;
        size_ = static_cast<uint32_t>(n);
    }
    void push_back(CorpusPos v) {
        grow(size_t{size_} + 1);
        ptr()[size_++] = v;
    }
    void emplace_back(CorpusPos v) { push_back(v); }
    void pop_back() { --size_; }
    template <class It>
    iterator insert(const_iterator at, It b, It e) {
        const size_t off = static_cast<size_t>(at - begin());
        const size_t n = static_cast<size_t>(std::distance(b, e));
        grow(size_ + n);
        CorpusPos* p = ptr();
        std::move_backward(p + off, p + size_, p + size_ + n);
        std::copy(b, e, p + off);
        size_ += static_cast<uint32_t>(n);
        return p + off;
    }
    iterator insert(const_iterator at, CorpusPos v) { return insert(at, &v, &v + 1); }
    iterator erase(const_iterator b, const_iterator e) {
        CorpusPos* p = ptr();
        const size_t off = static_cast<size_t>(b - p), n = static_cast<size_t>(e - b);
        std::move(p + off + n, p + size_, p + off);
        size_ -= static_cast<uint32_t>(n);
        return p + off;
    }
    iterator erase(const_iterator at) { return erase(at, at + 1); }
    CorpusPos* data() { return ptr(); }
    const CorpusPos* data() const { return ptr(); }
    CorpusPos& operator[](size_t i) { return ptr()[i]; }
    const CorpusPos& operator[](size_t i) const { return ptr()[i]; }
    CorpusPos& at(size_t i) {
        if (i >= size_) throw std::out_of_range("PosVec");
        return ptr()[i];
    }
    const CorpusPos& at(size_t i) const {
        if (i >= size_) throw std::out_of_range("PosVec");
        return ptr()[i];
    }
    CorpusPos& front() { return ptr()[0]; }
    const CorpusPos& front() const { return ptr()[0]; }
    CorpusPos& back() { return ptr()[size_ - 1]; }
    const CorpusPos& back() const { return ptr()[size_ - 1]; }
    iterator begin() { return ptr(); }
    iterator end() { return ptr() + size_; }
    const_iterator begin() const { return ptr(); }
    const_iterator end() const { return ptr() + size_; }
    const_iterator cbegin() const { return ptr(); }
    const_iterator cend() const { return ptr() + size_; }
    friend bool operator==(const PosVec& a, const PosVec& b) {
        return a.size_ == b.size_ && std::equal(a.begin(), a.end(), b.begin());
    }
    friend bool operator!=(const PosVec& a, const PosVec& b) { return !(a == b); }
    friend bool operator<(const PosVec& a, const PosVec& b) {
        return std::lexicographical_compare(a.begin(), a.end(), b.begin(), b.end());
    }

private:
    void steal(PosVec& o) {
        if (o.on_heap()) {
            heap_ = o.heap_;
            cap_ = o.cap_;
            o.cap_ = kInline;
        } else {
            std::copy(o.in_, o.in_ + o.size_, in_);
        }
        size_ = o.size_;
        o.size_ = 0;
    }
};

struct Match {
    PosVec positions;    // start position of each query token's span
    PosVec span_ends;    // end position (inclusive) of each token's span
    /// Names from `np:<node …>`-style anchors → region row (filled when anchor constraints run).
    LazyMap<std::string, RegionRef> named_regions;
    /// `label:dep_subtree(src)` — sorted unique token positions in the subtree (head + descendants).
    LazyMap<std::string, std::vector<CorpusPos>> named_dep_subtrees;
    /// Token-group sidecar props (`groups/<struct>.jsonl`), set for `<err>` / overlay group matches.
    std::vector<std::pair<std::string, std::string>> token_group_props;
    /// True when this match comes from token-group expansion (`<err>` etc.), not token chain.
    bool token_group_match = false;

    // Overall match extent: min/max across ALL positions and span_ends.
    // Safe for dependency queries where positions may not be in corpus order.
    CorpusPos first_pos() const {
        // Skip NO_HEAD slots (negated / skipped optional tokens): starting from
        // positions[0] returned -1 whenever the first slot was empty.
        CorpusPos mn = NO_HEAD;
        for (CorpusPos p : positions)
            if (p != NO_HEAD && (mn == NO_HEAD || p < mn)) mn = p;
        return mn == NO_HEAD ? 0 : mn;
    }
    CorpusPos last_pos() const {
        if (positions.empty()) return 0;
        // Use span_ends when present, otherwise positions
        CorpusPos mx = 0;
        for (size_t i = 0; i < positions.size(); ++i) {
            CorpusPos end = (!span_ends.empty()) ? span_ends[i] : positions[i];
            if (end != NO_HEAD && end > mx) mx = end;
        }
        return mx;
    }

    // Collect all matched corpus positions into a sorted vector.
    // Used by KWIC display to know which positions are "highlighted".
    std::vector<CorpusPos> matched_positions() const {
        std::vector<CorpusPos> out;
        for (size_t i = 0; i < positions.size(); ++i) {
            if (positions[i] == NO_HEAD) continue;
            CorpusPos end = (!span_ends.empty()) ? span_ends[i] : positions[i];
            for (CorpusPos p = positions[i]; p <= end; ++p)
                out.push_back(p);
        }
        for (const auto& kv : named_dep_subtrees) {
            for (CorpusPos p : kv.second)
                out.push_back(p);
        }
        std::sort(out.begin(), out.end());
        out.erase(std::unique(out.begin(), out.end()), out.end());
        return out;
    }
};

// O1: Lightweight name→position resolution. Build once from query, resolve at read time.
using NameIndexMap = std::unordered_map<std::string, size_t>;

inline NameIndexMap build_name_map(const TokenQuery& query) {
    NameIndexMap map;
    for (size_t i = 0; i < query.tokens.size(); ++i)
        if (!query.tokens[i].name.empty())
            map[query.tokens[i].name] = i;
    return map;
}

// Resolve a named token to its position in a match, using the name map.
inline CorpusPos resolve_name(const Match& m, const NameIndexMap& names,
                              const std::string& name) {
    auto it = names.find(name);
    if (it == names.end() || it->second >= m.positions.size()) return NO_HEAD;
    return m.positions[it->second];
}

/// Parallel `with` queries: resolve a label on the source match, then the target.
inline CorpusPos resolve_token_label_pair(const Match& src, const NameIndexMap& src_nm,
                                          const Match& tgt, const NameIndexMap* tgt_nm,
                                          const std::string& label) {
    CorpusPos p = resolve_name(src, src_nm, label);
    if (p != NO_HEAD) return p;
    if (tgt_nm) return resolve_name(tgt, *tgt_nm, label);
    return NO_HEAD;
}

/// Normalize attribute names from queries: `namespace/key` → `namespace.key`, except `col/Key` on a
/// feature-bundle column (kv_bundle_column), which stays slash-separated or maps to the split column
/// `col#Key` (for feats also the legacy `feats_Key`) when one exists — as QueryExecutor::normalize_attr.
std::string normalize_query_attr_name(const Corpus& corpus, const std::string& attr);

/// A feature-bundle column (`Key=Val|…`): a token attribute declared kv_pipe, or `feats` (a bundle by
/// default, also in indexes without the declaration). The declaration decides, not the name.
bool kv_bundle_column(const Corpus& corpus, const std::string& column);

/// True if `name` is `col/Key` on a feature-bundle column of the corpus (query form): sets the column and key.
bool kv_subkey(const Corpus& corpus, const std::string& name, std::string& column_out, std::string& key_out);

/// True if the corpus has a materialized split column for `col/Key` (`col#Key`; for feats also `feats_Key`).
bool kv_split_column_exists(const Corpus& corpus, const std::string& column, const std::string& key);
/// Value for one UD feature from a combined `feats` blob (`Key=Val|…`), or `"_"` if absent.
std::string feats_extract_value(std::string_view feats_blob, const std::string& feat_name);

/// Breaks in a sorted list of positions: 0 for a contiguous run.
inline size_t count_position_gaps(const std::vector<CorpusPos>& pos) {
    size_t g = 0;
    for (size_t i = 1; i < pos.size(); ++i)
        if (pos[i] > pos[i - 1] + 1) ++g;
    return g;
}

/// If `field` is `tcnt(region_label)`, returns the number of token positions in that named
/// region anchor, or in a `dep_subtree` binding. Returns `std::nullopt` if `field` is not `tcnt(...)`.
inline std::optional<std::string> evaluate_tcnt_tabulate_field(
    const Corpus& corpus, const Match& m, const NameIndexMap& name_map,
    const std::string& field) {
    // gaps(x): breaks in x's tokens (dep_subtree; regions are contiguous, token groups by members)
    if (field.size() >= 7 && field.compare(0, 5, "gaps(") == 0 && field.back() == ')') {
        const std::string g = field.substr(5, field.size() - 6);
        auto gs = m.named_dep_subtrees.find(g);
        if (gs != m.named_dep_subtrees.end()) return std::to_string(count_position_gaps(gs->second));
        if (m.named_regions.count(g)) return std::string("0");
        if (m.token_group_match) return std::to_string(count_position_gaps(m.matched_positions()));
        throw std::runtime_error("gaps(...) requires a dep_subtree or region binding; got '" + g + "'");
    }
    if (field.size() < 7 || field.compare(0, 5, "tcnt(") != 0 || field.back() != ')')
        return std::nullopt;
    const std::string inner = field.substr(5, field.size() - 6);
    if (inner.empty() || inner.find('.') != std::string::npos)
        throw std::runtime_error("Invalid tcnt(...) field: expected tcnt(region_name)");

    auto ds = m.named_dep_subtrees.find(inner);
    if (ds != m.named_dep_subtrees.end())
        return std::to_string(static_cast<long long>(ds->second.size()));

    auto nr = m.named_regions.find(inner);
    if (nr != m.named_regions.end()) {
        const RegionRef& rr = nr->second;
        if (!corpus.has_structure(rr.struct_name))
            return std::string("0");
        const auto& sa = corpus.structure(rr.struct_name);
        Region rg = sa.get(rr.region_idx);
        if (rg.start > rg.end)
            return std::string("0");
        return std::to_string(static_cast<long long>(rg.end - rg.start + 1));
    }
    if (resolve_name(m, name_map, inner) != NO_HEAD) {
        // For token-group anchor matches (`n:<err>; ...`), the label is represented in the
        // stripped name map as slot 0 so group-aware commands can project `n.*`. Here that
        // should count group member tokens, not be rejected as a query-token label.
        if (m.token_group_match)
            return std::to_string(static_cast<long long>(m.matched_positions().size()));
        throw std::runtime_error(
            "tcnt(...) counts tokens inside a named region anchor; '" + inner +
            "' refers to a query token, not a region binding");
    }
    throw std::runtime_error(
        "tcnt(...) requires a named region binding; '" + inner +
        "' does not refer to a region anchor from the query");
}

/// The values of positional attribute `pa` for the tokens of binding `label` (a named region,
/// a `dep_subtree`, or a token-group match), in corpus order, disjoint spans joined by " ... ".
/// Shared by forms(x) and spellout(x, attr); `fname` names the caller in error messages.
inline std::string spellout_binding(const Corpus& corpus, const Match& m, const NameIndexMap& name_map,
                                    const std::string& label, const PositionalAttr& pa, const char* fname) {
    auto emit_span = [&](CorpusPos start, CorpusPos end, std::string& out) {
        bool first = out.empty();
        for (CorpusPos p = start; p <= end; ++p) {
            if (!first) out += " ";
            out += std::string(pa.value_at(p));
            first = false;
        }
    };

    auto nr = m.named_regions.find(label);
    if (nr != m.named_regions.end()) {
        const RegionRef& rr = nr->second;
        if (!corpus.has_structure(rr.struct_name)) return std::string{};
        const auto& sa = corpus.structure(rr.struct_name);
        Region rg = sa.get(rr.region_idx);
        if (rg.start > rg.end) return std::string{};
        std::string out;
        emit_span(rg.start, rg.end, out);
        return out;
    }

    auto ds_sp = m.named_dep_subtrees.find(label);
    if (ds_sp != m.named_dep_subtrees.end()) {
        const auto& tok_positions = ds_sp->second;
        if (tok_positions.empty()) return std::string{};
        std::vector<CorpusPos> sorted = tok_positions;
        std::sort(sorted.begin(), sorted.end());
        std::vector<std::pair<CorpusPos, CorpusPos>> spans;
        CorpusPos rs = sorted[0], re = sorted[0];
        for (size_t i = 1; i < sorted.size(); ++i) {
            if (sorted[i] <= re + 1) {
                if (sorted[i] > re) re = sorted[i];
            } else {
                spans.emplace_back(rs, re);
                rs = re = sorted[i];
            }
        }
        spans.emplace_back(rs, re);
        std::string out;
        for (size_t i = 0; i < spans.size(); ++i) {
            if (i) out += " ... ";
            std::string part;
            emit_span(spans[i].first, spans[i].second, part);
            out += part;
        }
        return out;
    }

    if (resolve_name(m, name_map, label) != NO_HEAD && m.token_group_match) {
        std::vector<std::pair<CorpusPos, CorpusPos>> spans;
        spans.reserve(m.positions.size());
        for (size_t i = 0; i < m.positions.size(); ++i) {
            if (m.positions[i] == NO_HEAD) continue;
            CorpusPos e = (!m.span_ends.empty()) ? m.span_ends[i] : m.positions[i];
            spans.emplace_back(m.positions[i], e);
        }
        if (spans.empty()) return std::string{};
        std::sort(spans.begin(), spans.end());
        std::string out;
        for (size_t i = 0; i < spans.size(); ++i) {
            if (i) out += " ... ";
            std::string part;
            emit_span(spans[i].first, spans[i].second, part);
            out += part;
        }
        return out;
    }

    if (resolve_name(m, name_map, label) != NO_HEAD) {
        throw std::runtime_error(
            std::string(fname) + "(...) requires a named region anchor; '" + label +
            "' refers to a query token, not a region binding");
    }
    throw std::runtime_error(
        std::string(fname) + "(...) requires a named region binding; '" + label +
        "' does not refer to a region anchor from the query");
}

/// If `field` is `spellout(region_label,attr)`, returns token spellout text from
/// positional attr `attr` for that region/group, joining disjoint spans with " ... ".
inline std::optional<std::string> evaluate_spellout_tabulate_field(
    const Corpus& corpus, const Match& m, const NameIndexMap& name_map,
    const std::string& field) {
    if (field.size() < 13 || field.compare(0, 9, "spellout(") != 0 || field.back() != ')')
        return std::nullopt;
    const std::string inner = field.substr(9, field.size() - 10);
    size_t comma = inner.find(',');
    if (comma == std::string::npos || comma == 0 || comma + 1 >= inner.size())
        throw std::runtime_error("Invalid spellout(...) field: expected spellout(region_name,attr)");
    auto trim_spaces = [](std::string s) {
        while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.pop_back();
        size_t i = 0;
        while (i < s.size() && (s[i] == ' ' || s[i] == '\t')) ++i;
        if (i) s.erase(0, i);
        return s;
    };
    std::string label = trim_spaces(inner.substr(0, comma));
    std::string attr = trim_spaces(inner.substr(comma + 1));
    if (label.find('.') != std::string::npos || attr.find('.') != std::string::npos)
        throw std::runtime_error("Invalid spellout(...) field: expected spellout(region_name,attr)");
    if (!corpus.has_attr(attr))
        throw std::runtime_error("spellout(...) requires a positional attribute '" + attr + "'");
    const auto& pa = corpus.attr(attr);

    return spellout_binding(corpus, m, name_map, label, pa, "spellout");
}

/// If `field` is `forms(region_label)`: the forms of that binding's tokens — the same as
/// spellout(region_label, form).
inline std::optional<std::string> evaluate_forms_tabulate_field(
    const Corpus& corpus, const Match& m, const NameIndexMap& name_map,
    const std::string& field) {
    if (field.size() < 8 || field.compare(0, 6, "forms(") != 0 || field.back() != ')')
        return std::nullopt;
    const std::string inner = field.substr(6, field.size() - 7);
    if (inner.empty() || inner.find('.') != std::string::npos)
        throw std::runtime_error("Invalid forms(...) field: expected forms(region_name)");
    if (!corpus.has_attr("form"))
        throw std::runtime_error("forms(...) requires positional attribute 'form'");
    return spellout_binding(corpus, m, name_map, inner, corpus.attr("form"), "forms");
}

/// When `attr` is not on the bound region row, read it from a geometrically containing
/// super-region (same rules as anchor restriction super-region fallback).
inline std::optional<std::string> lookup_super_region_attr_value(
        const Corpus& corpus,
        const StructuralAttr& bound_sa,
        const std::string& bound_struct,
        size_t region_idx,
        const std::string& attr) {
    Region reg = bound_sa.get(region_idx);
    for (const auto& super_name : corpus.structure_names()) {
        if (super_name == bound_struct) continue;
        if (!corpus.has_structure(super_name)) continue;
        const auto& super_sa = corpus.structure(super_name);
        auto super_key = resolve_region_attr_key(super_sa, super_name, attr);
        if (!super_key) {
            RegionAttrParts parts;
            if (split_region_attr_name(attr, parts) && parts.struct_name == super_name) {
                super_key = resolve_region_attr_key(super_sa, super_name, parts.attr_name);
            }
        }
        if (!super_key) continue;
        std::optional<std::string> found;
        super_sa.for_each_region_at(reg.start, [&](size_t sidx) -> bool {
            Region sr = super_sa.get(sidx);
            if (sr.start <= reg.start && reg.end <= sr.end) {
                found = std::string(super_sa.region_value(*super_key, sidx));
                return false;
            }
            return true;
        });
        if (found) return found;
    }
    return std::nullopt;
}

/// Project one tabulate / group-by field. Throws `std::runtime_error` for unknown attribute
/// names (token, region, or named-region binding); empty string is only returned when the
/// attribute exists but has no value at this match (e.g. position outside a region).
std::string read_tabulate_field(const Corpus& corpus, const Match& m,
                                const NameIndexMap& name_map,
                                const std::string& field);

class PositionalAttr;
class StructuralAttr;

// Streaming aggregation (group/count/freq): integer-keyed buckets, decode for display.
struct AggregateBucketData {
    struct VecHash {
        size_t operator()(const std::vector<int64_t>& v) const noexcept;
    };
    struct VecEq {
        bool operator()(const std::vector<int64_t>& a, const std::vector<int64_t>& b) const noexcept {
            return a == b;
        }
    };

    struct Column {
        /// RegionFromBinding: `n.form` where `n` labels `<contr>` — same disambiguation as
        /// read_tabulate_field (named region before positional when both exist).
        enum class Kind { Positional, Region, RegionFromBinding, FeatsComposite } kind =
                Kind::Positional;
        enum class DateTransform { None, Year, Century, Decade, Month, Week, Day, Earliest, Latest, Precision, Strlen } date_transform =
                DateTransform::None;
        const PositionalAttr* pa = nullptr;
        const StructuralAttr* sa = nullptr;
        std::string region_attr_name;
        /// When kind == FeatsComposite: UD feature name (e.g. `Number`); `pa` is combined `feats`.
        std::string feats_sub_key;
        /// Named token for field anchor; empty = match start (first_pos).
        std::string named_anchor;
    };

    size_t total_hits = 0;
    bool total_exact = true;
    std::vector<Column> columns;
    std::unordered_map<std::vector<int64_t>, size_t, VecHash, VecEq> counts;

    // P7.2: buckets of the flat counters (one or two positional columns), kept in
    // their compact form: `flat_dense[id]` (one column) or packed keys
    // `id1 * flat_v2 + id2` in `flat_keys` / `flat_vals` (kFlatEmpty = free slot).
    // Read every bucket through for_each_bucket(), never `counts` alone.
    static constexpr uint64_t kFlatEmpty = ~uint64_t{0};
    int flat_ncols = 0;
    uint64_t flat_v2 = 1;
    std::vector<uint64_t> flat_dense;
    std::vector<uint64_t> flat_keys, flat_vals;

    /// f(const int64_t* key, size_t key_len, size_t count) for every bucket.
    template <class F>
    void for_each_bucket(F&& f) const {
        for (const auto& [k, c] : counts) f(k.data(), k.size(), c);
        int64_t key[2];
        for (size_t i = 0; i < flat_dense.size(); ++i) {
            if (!flat_dense[i]) continue;
            key[0] = static_cast<int64_t>(i);
            f(key, size_t{1}, static_cast<size_t>(flat_dense[i]));
        }
        for (size_t i = 0; i < flat_keys.size(); ++i) {
            if (flat_keys[i] == kFlatEmpty) continue;
            if (flat_ncols == 1) {
                key[0] = static_cast<int64_t>(flat_keys[i]);
            } else {
                key[0] = static_cast<int64_t>(flat_keys[i] / flat_v2);
                key[1] = static_cast<int64_t>(flat_keys[i] % flat_v2);
            }
            f(key, static_cast<size_t>(flat_ncols), static_cast<size_t>(flat_vals[i]));
        }
    }
    size_t bucket_count() const {
        size_t n = counts.size();
        for (uint64_t c : flat_dense) n += c != 0;
        for (uint64_t k : flat_keys) n += k != kFlatEmpty;
        return n;
    }

    struct RegionInternCol {
        std::unordered_map<std::string, int64_t> str_to_id;
        std::vector<std::string> id_to_str;
    };
    /// Parallel to columns; only used when column.kind == Region.
    std::vector<RegionInternCol> region_intern;
};

/// The date part an aggregate column's date transform asks for (core/dates); nullopt for None / Strlen.
inline std::optional<DatePart> aggregate_date_part(AggregateBucketData::Column::DateTransform t) {
    using T = AggregateBucketData::Column::DateTransform;
    switch (t) {
        case T::Year: return DatePart::Year;
        case T::Century: return DatePart::Century;
        case T::Decade: return DatePart::Decade;
        case T::Month: return DatePart::Month;
        case T::Week: return DatePart::Week;
        case T::Day: return DatePart::Day;
        case T::Earliest: return DatePart::Earliest;
        case T::Latest: return DatePart::Latest;
        case T::Precision: return DatePart::Precision;
        default: return std::nullopt;
    }
}

/// Decode one bucket key to the same tab-separated string as make_key/read_field.
std::string decode_aggregate_bucket_key(const AggregateBucketData& data,
                                          const std::vector<int64_t>& key);
std::string decode_aggregate_bucket_key(const AggregateBucketData& data,
                                          const int64_t* key, size_t key_len);

struct StatsMetricSpec {
    enum class Kind { Avg, Median } kind = Kind::Avg;
    std::string expr;
};

struct StatsMetricResult {
    size_t n_valid = 0;
    bool has_value = false;
    double value = 0.0;
};

struct StatsRowResult {
    std::string key;
    size_t n_total = 0;
    std::vector<StatsMetricResult> metrics;
};

struct MatchSet;

bool compute_stats_rows(const Corpus& corpus, const MatchSet& ms, const NameIndexMap& name_map,
                        const std::vector<std::string>& by_fields,
                        const std::vector<StatsMetricSpec>& metrics,
                        std::vector<StatsRowResult>& out_rows);

// `a:[A] =:X b:[B]` with X an equivalence layer whose classes cross texts (scope corpus or external: tuid, s_tuid)
// is an alignment: its result is source | target pairs, as `a:[A] with b:[B] :: a.X = b.X` gives them (2026-10-28).
// A layer kept within a text or sentence (coreference) leaves the two tokens one hit. executor_classes.cpp.
bool equiv_query_gives_pairs(const Corpus& corpus, const TokenQuery& q);
// The two-token matches of such a query as pairs (MatchSet::parallel); the matches are moved out.
void matches_as_pairs(MatchSet& ms);

// ── Region cursor for amortized O(1) region lookup ──────────────────────
//
// When iterating sorted corpus positions (e.g. from an inverted index posting
// list), this cursor advances linearly through the sorted region array,
// achieving amortized O(1) per lookup instead of O(log N) binary search.

struct RegionCursor {
    const Region* regions = nullptr;
    size_t n_regions = 0;
    size_t cur = 0;

    RegionCursor() = default;

    explicit RegionCursor(const StructuralAttr& sa)
        : regions(sa.region_data()), n_regions(sa.region_count()), cur(0) {}

    // Find the region containing pos. Assumes positions arrive in
    // non-decreasing order. Returns -1 if pos falls in a gap.
    int64_t find(CorpusPos pos) {
        while (cur < n_regions && regions[cur].end < pos)
            ++cur;
        if (cur < n_regions && regions[cur].start <= pos)
            return static_cast<int64_t>(cur);
        return -1;
    }

};

// ── Pre-resolved region filter (avoid re-parsing per match) ─────────────

struct ResolvedRegionFilter {
    const StructuralAttr* sa = nullptr;
    std::string attr_name;
    CompOp op = CompOp::EQ;
    std::string value;
    std::string anchor_name;
    bool has_reverse = false;
    bool regex = false;        // CQL-REGION-PATTERN (GlobalRegionFilter::regex)
    bool regex_full = false;
    bool numeric = false;      // the region attribute is declared numeric (query/numeric_compare.h)
    /// P4.14: precomputed restriction (GlobalRegionFilter::positions)
    std::shared_ptr<const std::vector<std::pair<int64_t, int64_t>>> positions;
    std::shared_ptr<const std::function<bool(int64_t)>> test;   // GlobalRegionFilter::test
};

struct Match;
/// Order hits by position (first token, then the rest): a sample (HitSample) in
/// corpus order.
void sort_matches_by_position(std::vector<Match>& matches);

struct MatchSet {
    std::vector<Match> matches;
    size_t num_tokens = 0;
    /// merged aligned pairs (merge_parallel_pairs): the number of positions of the source side, the
    /// pair's first ones (0: not pairs); a pair's example is its source's sentence
    size_t pair_source_width = 0;

    size_t total_count = 0;
    bool   total_exact = true;
    /// run_single_query with QueryOptions::sample / shuffle: the number of hits the
    /// sample was drawn from (0 otherwise).
    size_t sample_population = 0;

    // #16: Source | Target: pairs (source_match, target_match) when parallel query
    std::vector<std::pair<Match, Match>> parallel_matches;
    /// set by execute_parallel: the result is parallel_matches (possibly none)
    bool parallel = false;

    /// When set, group/count/freq used streaming buckets (matches may be empty).
    std::shared_ptr<AggregateBucketData> aggregate_buckets;

    // Debug info (always populated)
    size_t seed_token = 0;
    std::vector<size_t> cardinalities;
    /// Which execution path produced this result (e.g. "seq_merge2", "dep_bitset",
    /// "seq_probe", "generic"). Reported by `--timing` / JSON debug so benchmarks
    /// can detect a query silently falling off a fast path.
    std::string plan_path = "other";
    /// P4.1: the path that produced this result honoured QueryExecutor's position
    /// range (internal to the partitioned driver; always false otherwise).
    bool range_ok = false;
    /// Notes for the user on a query that ran but is probably not what was meant (a `with`
    /// whose sides nothing links); the JSON emitters write them as "warnings" when present.
    std::vector<std::string> warnings;
    /// P4.1: number of position ranges the query was split into (1 = not split).
    unsigned partitions = 1;
    /// The class join with an exact total: the distinct first tokens over all its pairs (the page may hold fewer
    /// pairs than the total); 0 otherwise.
    size_t pair_sources = 0;
    /// `with?` (an outer join): the source hits no target is aligned with, in corpus order (not in parallel_matches,
    /// which count, tabulate, … read as pairs)
    std::vector<Match> unpaired_sources;
};

/// P4.1: half-open corpus position range [lo, hi) of one partition.
struct PosRange {
    CorpusPos lo = 0;
    CorpusPos hi = 0;
};

// Query plan: start from the most selective token, expand outward.
struct QueryPlan {
    size_t seed = 0;
    struct Step {
        size_t from;
        size_t to;
        size_t edge_idx;
        bool   reversed;
    };
    std::vector<Step> steps;
    std::vector<size_t> cardinalities;
};

/// Progress and cancellation of a long count (pando-server background totals).
/// The executor publishes the hits counted so far and the corpus position its
/// scan has reached (ascending on the merge, bitmap and dependency paths), and
/// throws QueryCancelled at the next checkpoint once `cancel` is set.
struct ExecProgress {
    std::atomic<size_t> counted{0};
    std::atomic<int64_t> scanned{-1};
    /// a total estimated from a sample before counting (aligned queries: sampled_total), 0 = none
    std::atomic<size_t> estimate{0};
    std::atomic<bool> cancel{false};
    /// P4.1d: a range worker's progress: the query's own progress, whose cancel
    /// (a client's, a time limit's) stops the worker too; `on_tick` (set by
    /// execute_partitioned) publishes the ranges' sum at the worker's checkpoints.
    const ExecProgress* parent = nullptr;
    const std::function<void()>* on_tick = nullptr;
    bool cancelled() const {
        return cancel.load(std::memory_order_relaxed)
            || (parent && parent->cancel.load(std::memory_order_relaxed));
    }
};

/// P7.8: receives each hit's token starts / ends instead of a Match (see
/// QueryExecutor::set_hit_sink). `starts[i]` / `ends[i]` for query token i
/// (NO_HEAD for a skipped optional token).
struct HitSink {
    virtual ~HitSink() = default;
    virtual void hit(const CorpusPos* starts, const CorpusPos* ends, size_t n_tokens) = 0;
};

/// P7.10: a sort of a query's hits without keeping them. Pass 1 (build_sort_index)
/// counts the hits per sort key and orders the keys; a page is one more run of
/// the query (sorted_page) that keeps only the hits that fall on it. Memory: the
/// distinct keys and the page, not the hits.
struct SortIndex {
    std::vector<std::string> fields;
    size_t total = 0;
    std::unordered_map<uint64_t, uint32_t> rank_of;   // packed key → rank
    std::vector<uint32_t> rank_dense;                 // or by packed key: rank + 1 (0: no hit)
    std::vector<size_t> start;                        // rank → first position in the sorted order
};
/// The sort key of a hit as the materialised sort computes it (make_group_key),
/// and its order; equal strings are one key (their hits keep their order).
using SortKeyString = std::function<std::string(const Match&)>;
using SortKeyLess = std::function<bool(const std::string&, const std::string&)>;

struct QueryCancelled : std::runtime_error {
    QueryCancelled() : std::runtime_error("query cancelled") {}
};

class QueryExecutor {
public:
    explicit QueryExecutor(const Corpus& corpus);
    /// Report progress to `p` (nullptr = off) during execute(); see ExecProgress.
    void set_progress(ExecProgress* p) { progress_ = p; }
    /// P7.8: hand the hits of the next execute() to `s` instead of materialising
    /// them, when the query has no per-hit post filters (else they are
    /// materialised as usual). Afterwards sink_hits() says how many went to the
    /// sink; hits in the returned MatchSet did not. The query then runs on one
    /// thread. nullptr = off.
    void set_hit_sink(HitSink* s) { hit_sink_ = s; sink_hits_ = 0; }
    size_t sink_hits() const { return sink_hits_; }
    /// Whether the hits of `q` can go to a hit sink as far as the query itself
    /// says (no per-hit filters after the kernels); token anchors are decided at
    /// execution. A false here: the hits would all be materialised anyway.
    bool may_sink_hits(const TokenQuery& q) const;
    /// P7.10 pass 1 for `sort by fields` (one or two positional / region attribute
    /// fields, hits that reach the hit sink); nullptr when not supported (sort the
    /// materialised hits instead).
    std::shared_ptr<const SortIndex> build_sort_index(const TokenQuery& q, const std::vector<std::string>& fields,
                                                      const SortKeyString& key, const SortKeyLess& less);
    /// P7.10 pass 2: the hits at sorted positions [from, to) (fewer at the end),
    /// total_count = all hits; nullopt when the run does not match the index.
    std::optional<MatchSet> sorted_page(const TokenQuery& q, const SortIndex& si, size_t from, size_t to);
    /// Throw QueryCancelled when the progress block asks to stop (long loops outside
    /// the per-hit checkpoints: operand unions, lexicon scans).
    void check_cancelled() const {
        if (progress_ && progress_->cancelled()) throw QueryCancelled();
    }
    /// P4.1d: the most threads this query may use (a tier's `threads`; 0 = no
    /// cap: lexicon scans use up to min(usable CPUs, 8)). Taken from the
    /// request's ThreadBudgetScope when the executor is created.
    void set_thread_budget(unsigned t) { thread_budget_ = t; }
    unsigned thread_budget() const { return thread_budget_; }
    /// Alignment filters (`:: a.attr = b.attr`): by default, missing values
    /// (empty string or `_`) do not match. Set true to restore legacy behavior.
    void set_include_empty_alignment_values(bool v) { include_empty_alignment_values_ = v; }
    bool include_empty_alignment_values() const { return include_empty_alignment_values_; }

    // max_total_cap: when count_total and cap > 0, stop counting at cap and set total_exact=false
    // sample_size > 0: reservoir sample this many random matches (ignores max_matches for output).
    // random_seed: for reproducible --sample (default 0 uses time-based seed when sampling).
    // num_threads > 1 (P4.1): a total or an aggregation is computed over up to num_threads
    // position ranges in parallel (cut at sentence starts; see execute_partitioned). The
    // result is the single-threaded one: same total, buckets, and first page in order.
    MatchSet execute(const TokenQuery& query,
                     size_t max_matches = 0,
                     bool count_total = false,
                     size_t max_total_cap = 0,
                     size_t sample_size = 0,
                     uint32_t random_seed = 0,
                     unsigned num_threads = 1,
                     const std::vector<std::string>* aggregate_by_fields = nullptr,
                     bool skip_name_validation = false);

    // Relation layers (executor_layers.cpp): `>:head[:label]` rewritten into the basic tree; another layer
    // (`[A] >:deps [B]`) is traversed edge by edge in the generic expansion (find_layer_related)
    static bool rewrite_head_layer(const TokenQuery& q, TokenQuery& out);
    // The total of a two-token query over a thin (`inherit=head`) layer as the basic tree's total, corrected at the
    // layer's deviating tokens only; the page from the generic expansion. nullopt when the query is not of that
    // shape (or no total is asked, or the fast paths are off).
    std::optional<MatchSet> execute_layer_decomposed(const TokenQuery& q, size_t max_matches, bool count_total,
                                                     size_t max_total_cap, size_t sample_size, unsigned num_threads,
                                                     const std::vector<std::string>* aggregate_by_fields);
    // `a:[A] >:L b:[B] :: a !>:head b` (and the mirrored forms): the edges of a thin layer L that the basic tree
    // does not have come only from L's deviating tokens, so they are read off its stored edges (page and total).
    // nullopt when the query is not of that shape (or aggregates, samples, or the fast paths are off).
    std::optional<MatchSet> execute_layer_deviations(const TokenQuery& q, size_t max_matches, bool count_total,
                                                     size_t max_total_cap, size_t sample_size,
                                                     const std::vector<std::string>* aggregate_by_fields) const;
    // `a:[A] =:X b:[B]` over an equivalence layer X: the class join (executor_classes.cpp), each class touched by
    // the more selective side read once; exact total, page in hit order. nullopt when the query is not of that
    // shape (or aggregates, samples, or the fast paths are off).
    // Manatee's aligned corpora (TokenQuery::aligned_parts, `A within ces: B`), executor_aligned.cpp: A joined with
    // the segments aligned (s_tuid) with those of the corpus `ces` holding a hit of B; nullopt without them
    std::optional<MatchSet> execute_aligned(const TokenQuery& q, size_t max_matches, bool count_total,
                                            size_t max_total_cap, size_t sample_size,
                                            const std::vector<std::string>* aggregate_by_fields);
    // an aligned corpus's name as a region filter on a hit: the document attribute that has that value
    GlobalRegionFilter aligned_corpus_filter(const std::string& name, CompOp op) const;
    // The Manatee CQL dialect's unions (TokenQuery::union_alternatives) and Manatee's `within`
    // (TokenQuery::manatee_within), executor_manatee.cpp; nullopt when the query has neither (or samples)
    std::optional<MatchSet> execute_manatee(const TokenQuery& q, size_t max_matches, bool count_total,
                                            size_t max_total_cap, size_t sample_size,
                                            const std::vector<std::string>* aggregate_by_fields);
    std::optional<MatchSet> execute_class_join(const TokenQuery& q, size_t max_matches, bool count_total,
                                               size_t max_total_cap, size_t sample_size,
                                               const std::vector<std::string>* aggregate_by_fields) const;
    // `a:[A] with b:[B] :: a.X = b.X`, one token either side over one token or region attribute: the class join
    // (executor_classes.cpp) as source | target pairs. nullopt for any other shape.
    std::optional<MatchSet> execute_parallel_class_join(const TokenQuery& source, const TokenQuery& target,
                                                        const std::vector<GlobalAlignmentFilter>& align,
                                                        size_t max_matches, bool count_total) const;
    // The class join over the values of `attr` (a token or a region attribute) for a two-token query (its `::` region filters assigned by token
    // name); `with_self`: a token pairs with itself too (as `with` has it). Without count_total and with a page size, the
    // page alone when the first token is the narrower side (the total then inexact unless every hit is on it).
    std::optional<MatchSet> class_join(const TokenQuery& q, const std::string& attr, bool with_self,
                                       size_t max_matches, size_t max_total_cap,
                                       const std::vector<std::string>* aggregate_by_fields,
                                       bool count_total = true) const;
    // `[A] within L [having [C]]` / `not within L …` with L an equivalence layer: rewritten into a position filter
    // (the intervals of the classes in question). false when `within` names no equivalence layer.
    /// `lazy`: a page; tested per hit when the having side is frequent (lazy_class_min), or `always` (a sample)
    bool rewrite_within_class(const TokenQuery& q, TokenQuery& out, bool lazy = false, bool always = false) const;
    /// the having side's estimated hits from which a page tests each hit (fewer: computing their classes is cheaper);
    /// 50,000, PANDO_LAZY_CLASS_MIN for tests
    static size_t lazy_class_min();
    // The second `within` clause and later ones (TokenQuery::more_withins) as position filters; false when there are
    // none. Throws when one cannot be (a region clause on a query of more than one token).
    bool rewrite_more_withins(const TokenQuery& q, TokenQuery& out, bool lazy = false, bool always = false) const;
    /// The total of `q` estimated from a sample: `q` with its per-hit tests (GlobalRegionFilter::test) removed is
    /// counted, its hits in windows spread over the corpus are tested, and the share passing scales the count.
    /// Exact when the windows hold every hit (*exact says which). For a background count's estimate
    /// (ExecProgress::estimate), and a page's total where counting every hit would cost more (flexicorp-pando).
    size_t sampled_total(const TokenQuery& q, bool* exact = nullptr);
    /// `within s_tuid having …` / Manatee's `within de: …` as per-hit tests (the lazy rewrites); false otherwise
    bool lazy_aligned_query(const TokenQuery& q, TokenQuery& out);
    // A relation layer of the query (in its chain or a `::` filter) whose declared scope is wider than the corpus's
    // default_within (scope corpus, or another region): the default does not apply to that query.
    bool layer_crosses_default_within(const TokenQuery& q) const;
    // PANDO_FASTPATH=on (the default): the fast paths may be used
    static bool fastpaths_enabled();

    // #16: Source | Target: run source and target queries, join on source_query.global_alignment_filters.
    // Returns MatchSet with parallel_matches filled; matches is empty.
    MatchSet execute_parallel(const TokenQuery& source_query,
                              const TokenQuery& target_query,
                              size_t max_matches = 0,
                              bool count_total = false);
    // execute_parallel's join; `all_sources` (with `with?`) receives every source hit, to find the unpaired ones
    MatchSet execute_parallel_core(const TokenQuery& source_query, const TokenQuery& target_query,
                                   size_t max_matches, bool count_total, std::vector<Match>* all_sources);

    /// Single-token `label:dep_subtree(src)` executed as its own statement: `src` resolves to
    /// token positions via `source_name_map` / `MatchSet` (session named query or prior `Last`).
    MatchSet execute_dep_subtree_from_named(const TokenQuery& query,
                                            const MatchSet& source_matches,
                                            const NameIndexMap& source_name_map,
                                            size_t max_matches = 0,
                                            bool count_total = false,
                                            size_t max_total_cap = 0) const;

    /// Same token-name indices as execute() / Match.positions (strips region anchors first).
    static NameIndexMap build_name_map_for_stripped_query(const TokenQuery& query);

    /// RG-REG-5: how to bind named regions when a single anchor position is contained
    /// in multiple candidate rows (nested / overlapping / zero-width structural types).
    ///
    /// * Fanout (default): yield one Match per row that matches attrs/peer clauses.
    ///   For multiple anchor constraints, the Cartesian product is produced and each
    ///   fanned-out Match counts toward limits/caps as an independent match.
    /// * Innermost: pick the single tightest-enclosing row (smallest span containing
    ///   the anchor position); deterministic tiebreak on region_idx. Flat types behave
    ///   identically under both modes.
    enum class AnchorBindingMode { Fanout, Innermost };
    void set_anchor_binding_mode(AnchorBindingMode m) { anchor_binding_mode_ = m; }
    AnchorBindingMode anchor_binding_mode() const { return anchor_binding_mode_; }

    // ── Persistent names: alignment with an earlier statement ──────────────
    /// The hits of an earlier statement that bound a label, and its name map.
    struct LabelBinding {
        std::shared_ptr<const MatchSet> ms;
        NameIndexMap nm;
    };
    /// label → the earlier result that bound it (nullopt: no such label).
    using LabelLookup = std::function<std::optional<LabelBinding>(const std::string& label)>;
    /// Token and region labels a query binds.
    static std::vector<std::string> query_labels(const TokenQuery& query);
    /// `:: eng.s_tuid = nld.s_tuid` where `nld` is this query's token and `eng` a
    /// label of an earlier statement (names persist across statements): the values
    /// of `eng.s_tuid` over that statement's hits become a condition on `nld` (its
    /// token must carry one of them; multivalues: any shared component), and the
    /// filter is removed. Filters whose names are both local are left alone, as are
    /// names `lookup` does not know (validation reports them). Returns the number
    /// of filters bound.
    size_t bind_external_alignment(TokenQuery& query, const LabelLookup& lookup) const;

    /// P6.5e: the operand window of a progressive-page range worker (see below).
    bool windowed() const { return operand_window_.hi > operand_window_.lo; }
    const PosRange& operand_window() const { return operand_window_; }
    std::unordered_map<const void*, std::vector<uint64_t>>* window_id_bits() const { return window_id_bits_; }

private:
    bool include_empty_alignment_values_ = false;
    AnchorBindingMode anchor_binding_mode_ = AnchorBindingMode::Fanout;
    // ── Cardinality estimation (O(1) per EQ condition via rev.idx) ──────

    size_t estimate_cardinality(const ConditionPtr& cond) const;
    size_t estimate_leaf(const AttrCondition& ac) const;

    // ── Query planning ──────────────────────────────────────────────────

    QueryPlan plan_query(const TokenQuery& query) const;

    /// Fills `m.named_dep_subtrees` for each `dep_subtree` token that has a label.
    void materialize_dep_subtree_bindings(const TokenQuery& query, Match& m) const;

    // ── Per-position condition checking (avoids materializing sets) ─────

    bool check_conditions(CorpusPos pos, const ConditionPtr& cond) const;
    bool check_leaf(CorpusPos pos, const AttrCondition& ac) const;

    // Multivalue cardinality at a position (same rules as [nvals(attr) op N]).
    std::optional<int64_t> nvals_cardinality_at(CorpusPos pos, const std::string& attr_spec) const;

    // ── Relation traversal from a single position ───────────────────────

    // Given a position on one side of a relation, return positions on the
    // other side.  `reversed` means we're traversing the edge backward
    // (from the right token to the left token in the original query).
    std::vector<CorpusPos> find_related(CorpusPos pos,
                                        RelationType rel,
                                        bool reversed) const;

    // Callback-based variant: avoids heap allocation for SEQUENCE (the common case).
    // Calls f(related_pos) for each related position; f returns false to stop early.
    template<typename F>
    void for_each_related(CorpusPos pos, RelationType rel, bool reversed, F&& f) const {
        if (rel == RelationType::SEQUENCE) {
            if (reversed) {
                if (pos > 0) f(pos - 1);
            } else {
                if (pos + 1 < corpus_.size()) f(pos + 1);
            }
        } else {
            auto v = find_related(pos, rel, reversed);
            for (CorpusPos r : v)
                if (!f(r)) break;
        }
    }

    // The positions related to `pos` in a relation layer (`>:deps`, `<:deps:nsubj`, `>>:deps`): `rel` as in
    // find_related (a negated type is traversed as its positive form), distinct positions in corpus order.
    std::vector<CorpusPos> find_layer_related(CorpusPos pos, const QueryRelation& qr, RelationType rel,
                                              bool reversed) const;
    // The other members of pos's classes in an equivalence layer (`=:X`), in corpus order.
    std::vector<CorpusPos> find_class_mates(CorpusPos pos, const RelationDecl& decl) const;

    // `:: a >:X b` and the other relation filters: does the relation hold from `a` to `b` (`head` is the basic tree,
    // its label the dependent's deprel; a negated operator holds when the positive one does not)
    bool relation_holds(CorpusPos a, CorpusPos b, const QueryRelation& qr) const;

    // As above, through the relation's layer when it names one (`qr.layer`), else the basic tree.
    template<typename F>
    void for_each_related(CorpusPos pos, const QueryRelation& qr, RelationType rel, bool reversed, F&& f) const {
        if (qr.layer.empty()) {
            for_each_related(pos, rel, reversed, std::forward<F>(f));
            return;
        }
        for (CorpusPos r : find_layer_related(pos, qr, rel, reversed))
            if (!f(r)) break;
    }

    // ── Seed resolution (uses inverted index for the starting token) ────

    std::vector<CorpusPos> resolve_conditions(const ConditionPtr& cond) const;
    std::vector<CorpusPos> resolve_leaf(const AttrCondition& ac) const;

    // Lazy iteration: call f(pos) for each matching position; return false from f to stop.
    // Template version: avoids std::function overhead for the EQ leaf hot path.
    template<typename F>
    void for_each_seed_position(const ConditionPtr& cond, F&& f) const {
        // Fast path: simple EQ on a positional attribute — avoids std::function entirely.
        // Skip for multivalue attrs: component values aren't in the main lexicon,
        // so we must delegate to the impl which uses the .mv.rev index.
        if (cond && cond->is_leaf) {
            const AttrCondition& ac = cond->leaf;
            if (ac.op == CompOp::EQ && !ac.case_insensitive && !ac.diacritics_insensitive) {
                std::string name = normalize_attr(ac.attr);
                if (corpus_.has_attr(name) && !corpus_.is_multivalue(name)) {
                    const auto& pa = corpus_.attr(name);
                    LexiconId id = (ac.resolved_id >= 0)
                        ? static_cast<LexiconId>(ac.resolved_id)
                        : pa.lexicon().lookup(ac.value);
                    if (id == UNKNOWN_LEX) return;
                    pa.for_each_position_id(id, std::forward<F>(f));
                    return;
                }
            }
        }
        // Complex cases: delegate to non-template impl (AND/OR recursion, NEQ, regex, etc.)
        for_each_seed_position_impl(cond, std::function<bool(CorpusPos)>(std::forward<F>(f)));
    }

    // Non-template implementation for complex condition trees.
    void for_each_seed_position_impl(const ConditionPtr& cond,
                                     std::function<bool(CorpusPos)> f) const;

    // Expand one seed position through all plan steps and within-clause filter.
    // Calls emit(pm) for each complete partial match vector (size 2*n).
    // emit returns true to continue expanding, false to stop early.
    // within_span_semantics: true when corpus declares `nested=` or `overlapping=`
    // for this structure — use span-in-some-region check; false = fast path (one
    // `find_region` identity per match, correct for typical flat regions).
    void expand_seed(const TokenQuery& query, const QueryPlan& plan,
                     const StructuralAttr* within_sa, CorpusPos seed_p,
                     std::function<bool(std::vector<CorpusPos>&&)> emit,
                     bool within_span_semantics) const;

    // Expand one seed position to all full matches (for parallel execution).
    // Convenience wrapper around expand_seed that builds Match objects.
    std::vector<Match> expand_one_seed(const TokenQuery& query,
                                       const QueryPlan& plan,
                                       const StructuralAttr* within_sa,
                                       CorpusPos seed_p,
                                       bool within_span_semantics) const;

    // #25: Pre-resolve EQ string values to LexiconIds for integer comparison in check_leaf.
    void compile_conditions(const ConditionPtr& cond) const;
    void compile_query(const TokenQuery& query) const;

    /// Fail fast when a **token or region label** inside the query is used in the wrong role
    /// (see dev/VARIABLE-BINDINGS-CHECKLIST.md). Not related to session-level **named queries**
    /// (`GroupCommand.query_name`). Call on the pre–anchor-strip query.
    /// When `merge_labels_from` is set (parallel `source with target`), include that query's
    /// labels so `:: a.attr = b.attr` can name tokens from either side.
    void validate_query_name_bindings(const TokenQuery& query,
                                    const TokenQuery* merge_labels_from = nullptr) const;

    std::string normalize_attr(const std::string& attr) const;

    static std::vector<CorpusPos> intersect(const std::vector<CorpusPos>& a,
                                            const std::vector<CorpusPos>& b);
    static std::vector<CorpusPos> unite(const std::vector<CorpusPos>& a,
                                        const std::vector<CorpusPos>& b);

    // #12: Apply global filters (name_map built from query via build_name_map)
    void apply_region_filters(const TokenQuery& query, const NameIndexMap& name_map, MatchSet& result) const;
    void apply_global_filters(const TokenQuery& query, const NameIndexMap& name_map, MatchSet& result) const;

    // Region anchor constraint (from <s>, </s> in query)
    struct AnchorConstraint {
        size_t token_idx;          // index of the real token this anchor binds to
        std::string region;        // region name (e.g. "s")
        bool is_start;             // true = token must be at region start, false = at region end
        std::vector<std::pair<std::string, std::string>> attrs;  // optional attr constraints
        /// Non-empty → bind this region row to `named_regions[name]` (e.g. `np:<node …>`).
        std::string binding_name;
        /// Peer clauses from anchor text: `rchild` / `contains` (see `AnchorRegionClause`).
        std::vector<AnchorRegionClause> anchor_region_clauses;
        /// True: region-start anchor with no following token — enumerate all rows of `region`.
        bool region_enumeration = false;
    };

    /// Verify anchor constraints on m, fill m.named_regions for bindings; false = reject match.
    /// Single-binding convenience: in Fanout mode picks the first resolution, in
    /// Innermost mode picks the innermost row. Prefer `expand_anchor_constraints`
    /// on hot paths where fan-out should produce multiple output matches.
    bool resolve_anchor_constraints(Match& m,
                                    const std::vector<AnchorConstraint>& constraints) const;

    /// RG-REG-5 fan-out: enumerate every valid anchor-binding assignment for `base`
    /// (Cartesian product across constraints). `emit(m)` is called once per resolved
    /// Match; return false from emit to stop early. In Innermost mode at most one
    /// Match is emitted per input. Returns the number of emissions.
    size_t expand_anchor_constraints(
        const Match& base,
        const std::vector<AnchorConstraint>& constraints,
        const std::function<bool(Match&)>& emit) const;

    /// True if all `q.global_region_filters` hold (inline path; same as add_match filter).
    bool match_passes_inline_region_filters(const Match& m, const TokenQuery& q,
                                            const NameIndexMap& name_map) const;

    /// `np:<s> :: np.s_* = …` with no query tokens: scan region rows, bind name, apply :: filters.
    MatchSet execute_region_enumeration(const std::vector<AnchorConstraint>& anchor_constraints,
                                        const TokenQuery& q,
                                        size_t max_matches,
                                        bool count_total,
                                        size_t max_total_cap,
                                        size_t sample_size,
                                        uint32_t random_seed) const;

    // Strip anchor tokens from a query, returning the cleaned query and constraints
    static TokenQuery strip_anchors(const TokenQuery& query,
                                    std::vector<AnchorConstraint>& constraints);
    // Errors for anchors strip_anchors would drop (no token to attach to, second free region).
    void check_anchor_bindings(const TokenQuery& query) const;

    // Apply anchor constraints as post-filter
    void apply_anchor_filters(const std::vector<AnchorConstraint>& constraints,
                              MatchSet& result) const;

    // Apply within-having as post-filter
    void apply_within_having(const TokenQuery& query, MatchSet& result) const;
    /// P1.12: the post-filters as per-hit predicates (the apply_* functions filter
    /// a hit list with them).
    bool passes_within_having(const TokenQuery& query, const Match& m) const;
    bool passes_not_within(const TokenQuery& query, const Match& m) const;
    bool passes_containing(const TokenQuery& query, const Match& m) const;
    bool passes_position_orders(const TokenQuery& query, const NameIndexMap& name_map,
                                const Match& m) const;
    bool passes_post_filters(const TokenQuery& query, const NameIndexMap& name_map,
                             Match& m, MatchSet& scratch) const;
    bool within_having_active(const TokenQuery& query) const;
    /// P4.14: `within R having COND` → a precomputed restriction (the regions of R
    /// containing COND) when R is flat and COND resolves to postings.
    bool rewrite_within_having_mask(const TokenQuery& query, TokenQuery& out) const;
    /// One plain token: `:: a.S_attr` naming that token becomes the match's own filter, and
    /// `within S_attr="V"` drops `within S` (the filter already puts the token in a region of
    /// S), so the region-mask fast paths apply.
    bool rewrite_single_token_filters(const TokenQuery& query, TokenQuery& out) const;
    bool not_within_active(const TokenQuery& query) const;

    // Apply containing/not-containing clauses as post-filter
    void apply_containing(const TokenQuery& query, MatchSet& result) const;

    // Apply not-within as post-filter (inverts within)
    void apply_not_within(const TokenQuery& query, MatchSet& result) const;

    // Apply positional ordering constraints (:: a < b)
    void apply_position_orders(const TokenQuery& query, const NameIndexMap& name_map, MatchSet& result) const;

    bool match_survives_post_filters_for_aggregate(const TokenQuery& query,
                                                   const NameIndexMap& name_map,
                                                   const std::vector<AnchorConstraint>& anchor_constraints,
                                                   MatchSet& scratch,
                                                   const Match& m) const;

    // ── Fast aggregation path ────────────────────────────────────────────
    //
    // For single-token queries with aggregation and no complex post-filters,
    // bypass Match construction entirely. Iterates seed positions and
    // computes bucket keys using integer array lookups only.
    // Named anchors in aggregate fields must resolve to token index 0 (same as fill_aggregate_key).
    // RG-REG-7: `RegionFromBinding` columns are supported when every anchor constraint is
    // "simple" (token_idx=0, non-multi structural type, no peer clauses), in which case the
    // fast path resolves each anchor inline per seed position and reads the bound region row.
    bool try_fast_aggregate(const TokenQuery& q,
                            AggregateBucketData& agg,
                            const std::vector<ResolvedRegionFilter>& resolved_filters,
                            const std::vector<AnchorConstraint>& token_anchor_constraints,
                            size_t max_total_cap,
                            MatchSet& result,
                            const NameIndexMap& name_map) const;

    // Pre-resolve :: region filters to avoid per-match string parsing.
    /// P4.1b: the seeds of a (non-EQ) condition, sorted, materialised once per
    /// partitioned query and shared by its ranges; nullptr when not sharing or too large.
    std::shared_ptr<const std::vector<CorpusPos>> shared_seed_positions(const ConditionPtr& cond) const;
        std::vector<ResolvedRegionFilter> resolve_region_filters(
            const TokenQuery& q) const;

    const Corpus& corpus_;

    // ── P4.1: query-time range partitioning ─────────────────────────────
    //
    // execute() with num_threads > 1 splits a counting / aggregating query into
    // position ranges cut at sentence starts and runs execute_impl() once per
    // range on a worker executor (range_ set). Inside execute_impl the range is
    // folded into the start mask of the fast paths (build_start_mask), so a
    // match is counted by exactly one range: the one holding its start (sequence
    // paths) or its sentence (dependency paths, which never cross a cut), or its
    // seed (generic path). A path that honours the range sets
    // MatchSet::range_ok; any other path never sees the range and computes the
    // full answer, which the driver then returns as is (see execute_partitioned).
    const PosRange* range_ = nullptr;
    /// Workers run on a query the driver already compiled (compile_conditions
    /// writes into the shared AST, so it must not run concurrently).
    bool skip_compile_ = false;
    /// P1.12: the query's post-filters (`within … having`, `containing`, `not
    /// within`, position orders, `::` alignment / functions) run on each hit as it
    /// is found (add_resolved_match), not on the materialised hit list at the end.
    /// Set by execute_impl for its inner run.
    bool post_per_hit_ = false;
    /// With post_per_hit_ and a total: every hit is enumerated (max_matches 0, so
    /// no path counts past a full page without seeing the hits), only this many
    /// are kept (0: no limit).
    size_t store_cap_ = 0;
    /// apply_within_having: the last flat region checked (per executor; hits of a
    /// query arrive in order, so consecutive hits mostly share it).
    struct WithinHavingCache {
        const void* cond = nullptr;
        const void* sa = nullptr;
        int64_t rgn = -1;
        bool found = false;
    };
    mutable WithinHavingCache wh_cache_;
    /// P6.5e: materialised operands (id-set unions, `!=`, AND / OR lists) only
    /// cover these positions (hi == 0: the whole corpus). Set by the progressive
    /// page driver on its range workers: the range ± the longest match.
    PosRange operand_window_{};
    /// The progressive driver's id bitmaps (a regex's id set as a bitmap over the
    /// lexicon), shared by its range workers, which run one after the other.
    std::unordered_map<const void*, std::vector<uint64_t>>* window_id_bits_ = nullptr;
    /// P6.5e: a page (no total) whose operands would be huge unions is found
    /// range by range, growing, until the page is full — each range builds only
    /// its part of the operands. nullopt = not applicable.
    std::optional<MatchSet> execute_progressive_page(const TokenQuery& query, size_t max_matches,
                                                     uint32_t random_seed, bool skip_name_validation);

    MatchSet execute_impl(const TokenQuery& query,
                          size_t max_matches,
                          bool count_total,
                          size_t max_total_cap,
                          size_t sample_size,
                          uint32_t random_seed,
                          unsigned num_threads,
                          const std::vector<std::string>* aggregate_by_fields,
                          bool skip_name_validation);
    /// Runs the query over K position ranges in parallel; std::nullopt when the
    /// query is not worth splitting (page only, sampling, small corpus, …).
    std::optional<MatchSet> execute_partitioned(const TokenQuery& query,
                                                size_t max_matches,
                                                bool count_total,
                                                size_t max_total_cap,
                                                uint32_t random_seed,
                                                unsigned num_threads,
                                                const std::vector<std::string>* aggregate_by_fields,
                                                bool skip_name_validation);
    /// Worker executor for one range: shares the parent's caches (index files,
    /// fold maps, compiled regexes), has its own progress counters.
    QueryExecutor(const QueryExecutor& parent, const PosRange* range, ExecProgress* progress);

    // Caches of opened index files and derived lookup tables, shared by the
    // worker executors of one partitioned query (every access is under `mu`).
    struct Caches {
        std::unordered_map<std::string, FoldMap> fold_map;
        std::unordered_map<std::string, std::shared_ptr<FoldIndex>> fold_index;
        std::unordered_map<std::string, std::shared_ptr<DepPairIndex>> dep_pair;
        std::unordered_map<std::string, std::shared_ptr<BitmapIndex>> bitmap;
        std::mutex mu;
        std::unordered_map<std::string, std::unique_ptr<Regex>> regex;
        std::mutex regex_mu;
        /// Materialised merge operands (AND / regex / %c / … postings) of the query
        /// in progress, keyed by condition node: every fast path tried and every
        /// P4.1 range reuse the list built once. Filled only while `share_operands`
        /// is set (a top-level execute()), cleared when that query ends.
        bool share_operands = false;
        std::unordered_map<const void*, std::pair<std::shared_ptr<const void>, std::shared_ptr<void>>> operands;
        std::mutex operands_mu;
    };
    std::shared_ptr<Caches> caches_;

    // Fold map cache: keyed by "attr:mode" where mode is "lc", "noacc", "lcnoacc"
    const FoldMap& get_fold_map(const std::string& attr, bool case_fold, bool accent_fold) const;
    std::unordered_map<std::string, FoldMap>& fold_map_cache_;
    /// P1.6: opened `<attr>.fold_<mode>.perm` files (nullptr = not available).
    std::unordered_map<std::string, std::shared_ptr<FoldIndex>>& fold_index_cache_;
    // P5.2: edge postings per (head attr, child attr); nullptr = not built.
    std::unordered_map<std::string, std::shared_ptr<DepPairIndex>>& dep_pair_cache_;
    std::shared_ptr<DepPairIndex> dep_pair_index(const std::string& head_attr,
                                                 const std::string& child_attr) const;
    ExecProgress* progress_ = nullptr;
    unsigned thread_budget_ = current_thread_budget();
    HitSink* hit_sink_ = nullptr;
    size_t sink_hits_ = 0;
    mutable uint32_t progress_ticks_ = 0;
    /// Checkpoint in the counting loops: publishes (throttled; `force` per chunk)
    /// and throws QueryCancelled when asked to stop.
    void progress_tick(CorpusPos pos, size_t counted, bool force = false) const {
        if (!progress_) return;
        if (!force && ((++progress_ticks_) & 4095u) != 0) return;
        progress_->counted.store(counted, std::memory_order_relaxed);
        if (pos > progress_->scanned.load(std::memory_order_relaxed))
            progress_->scanned.store(pos, std::memory_order_relaxed);
        if (progress_->on_tick) (*progress_->on_tick)();
        if (progress_->cancelled()) throw QueryCancelled();
    }
    // P3.1: chunked bitmaps per attribute; nullptr = not built.
    std::unordered_map<std::string, std::shared_ptr<BitmapIndex>>& bitmap_cache_;
    std::shared_ptr<BitmapIndex> bitmap_index(const std::string& attr) const;
    /// P3.6: `<struct>.bnd.bm` (covered positions + region ends); nullptr = not built.
    std::shared_ptr<BitmapIndex> structure_bitmap(const std::string& name) const;
    /// Folded-value lookup: index file when present, else the in-memory FoldMap.
    std::vector<LexiconId> fold_lookup_ids(const std::string& attr, bool case_fold,
                                           bool accent_fold, const std::string& value) const;
    std::mutex& fold_map_mutex_;

    // Compiled patterns (Regex: RE2 or std::regex); matching is thread-safe,
    // only lookup / insertion needs regex_cache_mutex_.
    std::unordered_map<std::string, std::unique_ptr<Regex>>& regex_cache_;
    std::mutex& regex_cache_mutex_;  // protects cache insertion only
    /// The compiled pattern (cached per query executor tree). Throws on a bad pattern.
    const Regex& regex_for(const std::string& pattern) const;
    /// A REGEX / `!= /re/` leaf's pattern against one value.
    bool leaf_regex_eval(std::string_view val, const AttrCondition& ac) const;
    /// A multivalue leaf matched per component (regex, `!= /re/`, `%c` / `%d` =, !=)?
    static bool mv_component_leaf(const AttrCondition& ac);
    /// Does one component satisfy the leaf's value (regex match, or folded equality)?
    bool mv_component_test(std::string_view component, const AttrCondition& ac) const;
    /// The sorted .mv.lex ids of the components that satisfy the leaf's value.
    std::vector<int32_t> mv_matching_ids(const PositionalAttr& pa, const AttrCondition& ac) const;
    /// Does any component of the token at pos satisfy the leaf's value (before a `!=` negation)?
    bool mv_any_component(const PositionalAttr& pa, CorpusPos pos, const AttrCondition& ac) const;
    /// A `col/Key` leaf (=, !=, regex, != regex) on one feature bundle `Key=Val|…`; a missing key reads as "_".
    bool kv_entry_test(std::string_view bundle, const std::string& key, const AttrCondition& ac) const;
    /// P7.4: when `c` reads only `pa` (AND / OR of plain leaves on it; null = every
    /// token), `ids[id]` = whether the tokens with lexicon id `id` satisfy it.
    bool condition_ids_on_attr(const ConditionPtr& c, const PositionalAttr& pa,
                               std::vector<char>& ids) const;
};

} // namespace pando
