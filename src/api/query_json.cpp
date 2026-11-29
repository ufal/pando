#include "query/dialect/dialect.h"
#include "api/query_json.h"
#include "api/aligned_pieces.h"
#include "index/index_publish.h"
#include "core/json_utils.h"
#include "core/build_info.h"
#include "query/parser.h"
#include "subcorpus/restrict.h"
#include "index/bitmap_index.h"
#include "index/dep_pair_index.h"
#include "index/fold_index.h"
#include <cctype>
#include <filesystem>
#include <sstream>
#include <chrono>
#include <algorithm>
#include <map>
#include <iostream>
#include <set>
#include <cmath>
#include <unordered_map>
#include <iomanip>
#include <string_view>
#include <functional>

namespace pando {

namespace {
/// The query's language as FQS names it (query/dialect/dialect.h's dialects: native → pando-cql).
std::string query_language_name(const std::string& dialect) {
    const std::string d = normalize_dialect(dialect);
    if (d == "cwb") return "cwb-cql";
    if (d == "manatee") return "manatee-cql";
    if (d == "pmltq" || d == "tiger") return d;
    return "pando-cql";
}
} // namespace


// Same pipe boundaries as query/executor multivalue_eq (RG-5f).
static void add_mv_counts(std::string_view stored, size_t weight,
                          std::unordered_map<std::string, size_t>& counts) {
    if (stored.find('|') == std::string_view::npos) {
        counts[std::string(stored)] += weight;
        return;
    }
    size_t start = 0;
    while (start < stored.size()) {
        size_t p = stored.find('|', start);
        if (p == std::string_view::npos) p = stored.size();
        std::string_view seg = stored.substr(start, p - start);
        if (!seg.empty())
            counts[std::string(seg)] += weight;
        start = p + 1;
    }
}

std::vector<std::pair<std::string, size_t>> positional_attr_show_values_mv(const PositionalAttr& pa,
                                                                           bool split_mv) {
    std::unordered_map<std::string, size_t> counts;
    const auto& lex = pa.lexicon();
    for (LexiconId id = 0; id < lex.size(); ++id) {
        size_t cnt = pa.count_of_id(id);
        if (cnt == 0) continue;
        if (split_mv)
            add_mv_counts(lex.get(id), cnt, counts);
        else
            counts[std::string(lex.get(id))] += cnt;
    }
    std::vector<std::pair<std::string, size_t>> entries(counts.begin(), counts.end());
    std::sort(entries.begin(), entries.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });
    return entries;
}

std::vector<std::pair<std::string, size_t>> region_attr_show_values_mv(const StructuralAttr& sa,
                                                                         const std::string& region_attr,
                                                                         bool split_mv) {
    std::unordered_map<std::string, size_t> counts;
    size_t n = sa.region_count();
    for (size_t i = 0; i < n; ++i) {
        std::string_view v = sa.region_value(region_attr, i);
        if (split_mv)
            add_mv_counts(v, 1, counts);
        else
            counts[std::string(v)] += 1;
    }
    std::vector<std::pair<std::string, size_t>> entries(counts.begin(), counts.end());
    std::sort(entries.begin(), entries.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });
    return entries;
}

// (declared in query_json.h: program_api uses it for tabulate row contexts)
std::string fragment_tok_id(const Corpus& corpus, CorpusPos p) {
    if (corpus.has_attr("id")) {
        std::string_view v = corpus.attr("id").value_at(p);
        if (!v.empty() && v != "_") return std::string(v);
    }
    return "w-" + std::to_string(p + 1);
}

namespace {

std::string corpus_json_name(const Corpus& corpus) { return corpus.display_name(); }

std::string xml_esc(std::string_view v) {
    std::string o;
    o.reserve(v.size() + 8);
    for (char c : v) {
        switch (c) {
            case '&': o += "&amp;"; break;
            case '<': o += "&lt;"; break;
            case '>': o += "&gt;"; break;
            case '"': o += "&quot;"; break;
            default: o += c;
        }
    }
    return o;
}

bool xml_name_ok(const std::string& n) {
    if (n.empty() || !(std::isalpha(static_cast<unsigned char>(n[0])) || n[0] == '_')) return false;
    for (char c : n)
        if (!(std::isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '-' || c == '.')) return false;
    return true;
}

/// Token id for the fragment / highlight map: the corpus' own `id` attribute
/// when it has one (TEITOK xml:ids), else `w-<position + 1>`.

/// `<tok id=… attr=… head=…>form</tok>` for position p, `attrs` the positional attributes to show.
static void append_tok_xml(std::string& out, const Corpus& corpus, CorpusPos p,
                           const std::vector<std::pair<std::string, const PositionalAttr*>>& attrs) {
    const auto& form = corpus.attr("form");
    out += "<tok id=\"" + xml_esc(fragment_tok_id(corpus, p)) + "\"";
    for (const auto& [name, pa] : attrs) {
        if (name == "head" && corpus.has_deps()) continue;   // written below, as the head's token id
        std::string_view v = pa->value_at(p);
        if (v.empty() || v == "_") continue;
        out += ' ' + name + "=\"" + xml_esc(v) + "\"";
    }
    if (corpus.has_deps()) {
        const CorpusPos h = corpus.deps().head(p);
        if (h != NO_HEAD && h >= 0) out += " head=\"" + xml_esc(fragment_tok_id(corpus, h)) + "\"";
    }
    out += '>' + xml_esc(form.value_at(p)) + "</tok>";
}

/// The context [lo, hi] as TEITOK-style XML: `<s id="s-N">` around sentence
/// parts, `<tok id=… attr=… head=…>form</tok>`, tokens separated by spaces.
std::string build_fragment(const Corpus& corpus, CorpusPos lo, CorpusPos hi,
                           const std::vector<std::string>& attr_names) {
    const StructuralAttr* s = corpus.has_structure("s") ? &corpus.structure("s") : nullptr;
    std::vector<std::pair<std::string, const PositionalAttr*>> attrs;
    for (const auto& a : attr_names) {
        if (a == "form" || a == "id" || !corpus.has_attr(a) || Corpus::is_internal_attr_name(a) || !xml_name_ok(a))
            continue;
        attrs.emplace_back(a, &corpus.attr(a));
    }
    std::string out;
    int64_t open_s = -1;
    for (CorpusPos p = lo; p <= hi; ++p) {
        const int64_t ri = s ? s->find_region(p) : -1;
        if (ri != open_s) {
            if (open_s >= 0) out += "</s>";
            if (!out.empty()) out += ' ';
            if (ri >= 0) out += "<s id=\"s-" + std::to_string(ri + 1) + "\">";
            open_s = ri;
        } else if (p > lo) {
            out += ' ';
        }
        append_tok_xml(out, corpus, p, attrs);
    }
    if (open_s >= 0) out += "</s>";
    return out;
}

/// A region as its own element: `<s id=… tuid=…>` with every attribute of the region (what `named_regions`
/// lists as `attrs`), its tokens as `<tok>` children, `</s>`. Cut after kRegionXmlMaxTokens tokens
/// (`truncated`; the element is still closed). A structure or attribute name that is no XML name is left out.
static constexpr size_t kRegionXmlMaxTokens = 5000;
static std::string build_region_xml(const Corpus& corpus, const std::string& struct_name,
                                    const std::vector<std::pair<std::string, std::string>>& region_attrs,
                                    CorpusPos lo, CorpusPos hi, const std::vector<std::string>& attr_names,
                                    bool& truncated, const std::string& tag_override = "") {
    std::vector<std::pair<std::string, const PositionalAttr*>> attrs;
    for (const auto& a : attr_names) {
        if (a == "form" || a == "id" || !corpus.has_attr(a) || Corpus::is_internal_attr_name(a) || !xml_name_ok(a))
            continue;
        attrs.emplace_back(a, &corpus.attr(a));
    }
    const std::string& chosen_tag = tag_override.empty() ? struct_name : tag_override;
    const std::string tag = xml_name_ok(chosen_tag) ? chosen_tag : "region";
    std::string out = "<" + tag;
    for (const auto& [name, value] : region_attrs)
        if (xml_name_ok(name)) out += ' ' + name + "=\"" + xml_esc(value) + "\"";
    out += '>';
    truncated = false;
    for (CorpusPos p = lo; p <= hi; ++p) {
        if (p - lo >= static_cast<CorpusPos>(kRegionXmlMaxTokens)) { truncated = true; break; }
        if (p > lo) out += ' ';
        append_tok_xml(out, corpus, p, attrs);
    }
    return out + "</" + tag + ">";
}

/// The members of a token group as runs of adjacent positions (the spans of `m`, merged where they touch).
static std::vector<std::pair<CorpusPos, CorpusPos>> group_runs(const Match& m) {
    std::vector<std::pair<CorpusPos, CorpusPos>> runs;
    for (size_t t = 0; t < m.positions.size(); ++t) {
        const CorpusPos a = m.positions[t];
        const CorpusPos b = m.span_ends.empty() ? a : m.span_ends[t];
        if (b < a) continue;   // no members (a group without tokens)
        runs.emplace_back(a, b);
    }
    std::sort(runs.begin(), runs.end());
    std::vector<std::pair<CorpusPos, CorpusPos>> merged;
    for (const auto& r : runs) {
        if (!merged.empty() && r.first <= merged.back().second + 1)
            merged.back().second = std::max(merged.back().second, r.second);
        else
            merged.push_back(r);
    }
    return merged;
}

/// A token group as its own element, `<s tuid=… id=…>` with its members as `<tok>`s in text order and a
/// `<gap reason="discontinuous"/>` where tokens between two runs are left out; a group without members is
/// `<s tuid=… id=…/>`. `tag_override` empty: the layer's own name.
static std::string build_group_xml(const Corpus& corpus, const std::string& layer, const std::string& tag_override,
                                   const std::vector<std::pair<std::string, std::string>>& group_attrs,
                                   const std::vector<std::pair<CorpusPos, CorpusPos>>& runs,
                                   const std::vector<std::string>& attr_names, bool& truncated) {
    std::vector<std::pair<std::string, const PositionalAttr*>> attrs;
    for (const auto& a : attr_names) {
        // (the layer's own columns, `sg_gid`, `sg_tuid`, are its membership: they are on the element)
        if (a.compare(0, layer.size() + 1, layer + "_") == 0) continue;
        if (a == "form" || a == "id" || !corpus.has_attr(a) || Corpus::is_internal_attr_name(a) || !xml_name_ok(a))
            continue;
        attrs.emplace_back(a, &corpus.attr(a));
    }
    const std::string& chosen = tag_override.empty() ? layer : tag_override;
    const std::string tag = xml_name_ok(chosen) ? chosen : "region";
    std::string out = "<" + tag;
    for (const auto& [name, value] : group_attrs)
        if (xml_name_ok(name)) out += ' ' + name + "=\"" + xml_esc(value) + "\"";
    truncated = false;
    if (runs.empty()) return out + "/>";
    out += '>';
    size_t n = 0;
    for (size_t r = 0; r < runs.size() && !truncated; ++r) {
        if (r > 0) out += " <gap reason=\"discontinuous\"/>";
        for (CorpusPos p = runs[r].first; p <= runs[r].second; ++p) {
            if (++n > kRegionXmlMaxTokens) { truncated = true; break; }
            if (n > 1 || r > 0) out += ' ';
            append_tok_xml(out, corpus, p, attrs);
        }
    }
    return out + "</" + tag + ">";
}

/// The text of a token group: its members' forms, `…` where tokens between two runs are left out.
static std::string group_text(const Corpus& corpus, const std::vector<std::pair<CorpusPos, CorpusPos>>& runs) {
    if (!corpus.has_attr("form")) return "";
    const auto& form = corpus.attr("form");
    std::string out;
    for (size_t r = 0; r < runs.size(); ++r) {
        if (r > 0) out += " \xE2\x80\xA6";
        for (CorpusPos p = runs[r].first; p <= runs[r].second; ++p) {
            if (!out.empty()) out += ' ';
            out += std::string(form.value_at(p));
        }
    }
    return out;
}

size_t region_attr_vocab(const Corpus& corpus,
                         const StructuralAttr& sa,
                         const std::string& struct_name,
                         const std::string& rkey) {
    const std::string composite = struct_name + "_" + rkey;
    bool split_mv = corpus.is_multivalue(composite);
    if (sa.has_region_value_reverse(rkey) && !split_mv)
        return static_cast<size_t>(sa.region_attr_lex_size(rkey));
    return region_attr_show_values_mv(sa, rkey, split_mv).size();
}

}  // namespace

std::pair<MatchSet, double> run_single_query(const Corpus& corpus,
                                            const std::string& query_text,
                                            const QueryOptions& opts) {
    return run_single_query(corpus, query_text, opts, nullptr);
}

Program parse_query_program(const Corpus& corpus, const std::string& query_text, const QueryOptions& opts) {
    Program prog = parse_in_dialect(query_text, opts.dialect, ParserOptions{opts.strict_quoted_strings, opts.default_attr}, &corpus);
    if (opts.subcorpus && opts.subcorpus->sc)
        for (auto& st : prog) restrict_statement_to_subcorpus(corpus, st, opts.subcorpus->sc->set_ptr());
    return prog;
}

std::string subcorpus_cache_key(const QueryOptions& opts) {
    if (!opts.subcorpus || !opts.subcorpus->sc) return {};
    return opts.subcorpus->sc->key();   // the mode changes no hit (only statistics)
}

bool query_is_parallel(const std::string& query_text, bool strict_quoted_strings, const std::string& dialect) {
    if (query_text.find("with") == std::string::npos) return false;
    try {
        Program prog = parse_in_dialect(query_text, dialect, ParserOptions{strict_quoted_strings});
        return !prog.empty() && prog[0].has_query && prog[0].is_parallel;
    } catch (const std::exception&) {
        return false;
    }
}

bool query_gives_pairs(const Corpus& corpus, const std::string& query_text, bool strict_quoted_strings,
                       const std::string& dialect) {
    if (query_text.find("with") == std::string::npos && query_text.find("=:") == std::string::npos) return false;
    try {
        Program prog = parse_in_dialect(query_text, dialect, ParserOptions{strict_quoted_strings}, &corpus);
        if (prog.empty() || !prog[0].has_query) return false;
        return prog[0].is_parallel || (prog.size() == 1 && equiv_query_gives_pairs(corpus, prog[0].query));
    } catch (const std::exception&) {
        return false;
    }
}

std::pair<MatchSet, double> run_single_query(const Corpus& corpus,
                                            const std::string& query_text,
                                            const QueryOptions& opts,
                                            ExecProgress* progress) {
    Program prog = parse_query_program(corpus, query_text, opts);
    if (prog.empty() || !prog[0].has_query)
        return {MatchSet{}, 0.0};

    QueryExecutor executor(corpus);
    executor.set_include_empty_alignment_values(opts.allow_empty_alignment);
    if (progress) executor.set_progress(progress);
    size_t max_m = opts.offset + opts.limit;
    bool count_t = opts.total;
    size_t max_total_cap = (opts.total && opts.max_total > 0) ? opts.max_total : 0;

    auto t0 = std::chrono::high_resolution_clock::now();
    if ((opts.sample > 0 || opts.shuffle) && !prog[0].is_parallel) {
        // the hits with the smallest hash of (seed, hit): a sample of N, or the first
        // offset + limit of the shuffled order (HitSample)
        size_t k = opts.sample;
        if (opts.shuffle) k = opts.sample > 0 ? std::min(opts.sample, max_m) : max_m;
        MatchSet ms = executor.execute(prog[0].query, 0, true, 0, std::max<size_t>(k, 1), opts.seed, 1);
        if (k == 0) ms.matches.clear();
        const size_t population = ms.total_count;
        if (!opts.shuffle) sort_matches_by_position(ms.matches);
        ms.sample_population = population;
        ms.total_count = opts.sample > 0 ? std::min(opts.sample, population) : population;
        ms.total_exact = true;
        auto t1 = std::chrono::high_resolution_clock::now();
        return {std::move(ms), std::chrono::duration<double, std::milli>(t1 - t0).count()};
    }
    if (prog[0].is_parallel) {
        // every aligned pair (a page is cut from them in to_query_result_json); with
        // max_total, at most that many and the total marked inexact when reached. Without
        // max_total, the class join gives the pairs up to the page's end and counts the
        // rest (total_count, pair_sources), only the page when no total is asked; any other
        // path keeps every pair, or with no total asked stops at the page's end.
        const size_t cap = opts.max_total;
        const size_t page_end = opts.limit == 0 ? 0 : opts.offset + opts.limit;
        // rows per source (group "source") need every partner of a row, and a row total that is not the page
        // size: every pair, as `with?` (unless max_total caps them)
        const bool all_pairs = opts.group_by_source && cap == 0;
        MatchSet ms = executor.execute_parallel(prog[0].query, prog[0].target_query,
                                                all_pairs ? 0 : (cap > 0 ? cap : page_end),
                                                all_pairs || (cap == 0 && (opts.total || page_end == 0)));
        if (opts.group_by_source && !all_pairs && ms.plan_path == "class_join")   // rows need every pair of a source
            ms = executor.execute_parallel(prog[0].query, prog[0].target_query, 0, true);
        const bool paged = cap == 0 && ms.plan_path == "class_join";
        if (!paged && cap == 0 && page_end > 0 && ms.parallel_matches.size() < ms.total_count)
            ms = executor.execute_parallel(prog[0].query, prog[0].target_query, 0, true);
        if (cap > 0 && ms.parallel_matches.size() >= cap) ms.total_exact = false;
        if (!paged) ms.total_count = ms.parallel_matches.size();
        // (rows per source and `with?` hold every pair: the total is exact)
        if (!paged && cap == 0 && !opts.total && page_end > 0 && ms.parallel_matches.size() >= page_end
            && !opts.group_by_source && !prog[0].query.parallel_outer)
            ms.total_exact = false;
        auto t1 = std::chrono::high_resolution_clock::now();
        return {std::move(ms), std::chrono::duration<double, std::milli>(t1 - t0).count()};
    }
    if (equiv_query_gives_pairs(corpus, prog[0].query)) {
        // `=:X` over an alignment layer: pairs (a page is cut in to_query_result_json), as for `with`: up to the
        // page's end, the total counted when asked (with max_total, at most that many, the total marked inexact
        // when reached)
        const size_t cap = opts.max_total;
        const size_t page_end = opts.limit == 0 ? 0 : opts.offset + opts.limit;
        MatchSet ms = executor.execute(prog[0].query, page_end > 0 && (cap == 0 || page_end < cap) ? page_end : cap,
                                       opts.total || page_end == 0, cap, 0, 0, std::max(1u, opts.threads));
        // another path than the class join counts no sources: every pair then, as before
        if (ms.plan_path != "class_join" && ms.matches.size() < ms.total_count && ms.total_exact)
            ms = executor.execute(prog[0].query, cap, true, cap, 0, 0, std::max(1u, opts.threads));
        matches_as_pairs(ms);
        if (cap > 0 && ms.total_count >= cap) ms.total_exact = false;
        auto t1 = std::chrono::high_resolution_clock::now();
        return {std::move(ms), std::chrono::duration<double, std::milli>(t1 - t0).count()};
    }
    MatchSet ms = executor.execute(prog[0].query, max_m, count_t, max_total_cap, 0, 0,
                                   std::max(1u, opts.threads));
    auto t1 = std::chrono::high_resolution_clock::now();
    double elapsed = std::chrono::duration<double, std::milli>(t1 - t0).count();
    return {std::move(ms), elapsed};
}

// One hit of a /query page: doc, match span, context, named regions, tokens, and in
// fragment mode its TEITOK-style XML with a highlight map. `group_offset` numbers the
// query tokens of an aligned target after those of its source. `region_only`: the query is
// named regions without query tokens (`np:<node …> :: …`): the match is the region's span,
// but there is no query token to colour, so no token group is reported.
static void emit_hit_json(std::ostringstream& out, const Corpus& corpus, const Match& m,
                          const QueryOptions& opts,
                          const std::function<std::string(size_t)>& group_name,
                          size_t group_offset = 0, bool region_only = false,
                          const std::vector<bool>* derived = nullptr) {
    // a derived binding (`np:dep_subtree(n)`) has a slot in Match.positions (its head) but is
    // not a query token: it is reported as a region-like group with its own tokens
    auto is_derived = [&](size_t t) {
        return derived && t + group_offset < derived->size() && (*derived)[t + group_offset];
    };
    CorpusPos match_start = m.first_pos();
    CorpusPos match_end   = m.last_pos();
    auto doc_id = lookup_doc_id(corpus, match_start);
    auto ctx = build_context(corpus, m, opts.context, opts.sentence);

    out << "      {";
    out << "\"doc_id\": " << (doc_id.empty() ? "null" : jstr(doc_id));
    out << ", \"match_start\": " << match_start << ", \"match_end\": " << match_end;
    // a token group (`g:<sg …>`): the members, not the hull from the first to the last of them
    std::vector<std::pair<CorpusPos, CorpusPos>> group_run_list;
    if (m.token_group_match) {
        group_run_list = group_runs(m);
        ctx.match = group_text(corpus, group_run_list);
    }
    out << ", \"context\": {\"left\": " << jstr(ctx.left)
        << ", \"match\": " << jstr(ctx.match) << ", \"right\": " << jstr(ctx.right) << "}";
    if (opts.kwic_view.on) write_kwic_view(out, corpus, opts.kwic_view, match_start, match_end + 1);
    write_aligned_json(out, corpus, m, opts.aligned, opts.aligned_where, opts.aligned_max);
    if (m.token_group_match) {
        std::string layer, gid;
        std::vector<std::pair<std::string, std::string>> gattrs;
        for (const auto& [k, v] : m.token_group_props) {
            if (k == "@struct") layer = v;
            else if (k == "@id") gid = v;
            else if (!k.empty() && k[0] != '@' && !v.empty() && v != "_") gattrs.emplace_back(k, v);
        }
        if (!gid.empty()) gattrs.insert(gattrs.begin(), {"id", gid});
        out << ", \"token_group\": {\"struct\": " << jstr(layer) << ", \"id\": " << jstr(gid) << ", \"attrs\": {";
        for (size_t i = 0; i < gattrs.size(); ++i)
            out << (i ? ", " : "") << jstr(gattrs[i].first) << ": " << jstr(gattrs[i].second);
        out << "}, \"runs\": [";
        for (size_t i = 0; i < group_run_list.size(); ++i)
            out << (i ? ", " : "") << "[" << group_run_list[i].first << ", " << group_run_list[i].second << "]";
        out << "], \"empty\": " << (group_run_list.empty() ? "true" : "false")
            << ", \"discontinuous\": " << (group_run_list.size() > 1 ? "true" : "false") << ", \"tok_ids\": [";
        bool first_id = true;
        for (const auto& [a, b] : group_run_list)
            for (CorpusPos p = a; p <= b; ++p) { out << (first_id ? "" : ", ") << jstr(fragment_tok_id(corpus, p)); first_id = false; }
        out << "]";
        if (opts.region_xml) {
            bool cut = false;
            out << ", \"xml\": " << jstr(build_group_xml(corpus, layer, opts.region_xml_tag, gattrs, group_run_list,
                                                       opts.attrs.empty() ? corpus.attr_names() : opts.attrs, cut));
            if (cut) out << ", \"xml_truncated\": true";
        }
        out << "}";
    }
    // named regions (`np:<node …>`): span and id, so a UI can show the whole region
    struct NamedSpan {
        std::string name, struct_name, id; size_t idx; CorpusPos start, end;
        std::vector<std::pair<std::string, std::string>> attrs;  // the region's own attributes
    };
    std::vector<NamedSpan> named_spans;
    auto write_region_attrs = [](std::ostream& o, const std::vector<std::pair<std::string, std::string>>& as) {
        if (as.empty()) return;
        o << ", \"attrs\": {";
        for (size_t i = 0; i < as.size(); ++i) o << (i ? ", " : "") << jstr(as[i].first) << ": " << jstr(as[i].second);
        o << "}";
    };
    for (const auto& [nm, rr] : m.named_regions) {
        NamedSpan ns{nm, rr.struct_name, "", rr.region_idx, NO_HEAD, NO_HEAD, {}};
        if (corpus.has_structure(rr.struct_name)) {
            const auto& sa = corpus.structure(rr.struct_name);
            if (rr.region_idx < sa.region_count()) {
                ns.start = sa.region_data()[rr.region_idx].start;
                ns.end = sa.region_data()[rr.region_idx].end;
                if (sa.has_region_attr("id")) ns.id = std::string(sa.region_value("id", rr.region_idx));
                // all of them, whatever the structure is (a tree node, an entity, an error, a
                // clause, …): which ones to show is the UI's choice
                for (const auto& an : sa.region_attr_names()) {
                    auto v = sa.region_value(an, rr.region_idx);
                    if (v.empty() || v == "_") continue;
                    ns.attrs.emplace_back(an, std::string(v));
                }
            }
        }
        named_spans.push_back(std::move(ns));
    }
    // outer regions first, then by name (the map has no order)
    std::sort(named_spans.begin(), named_spans.end(), [](const NamedSpan& a, const NamedSpan& b) {
        if (a.start != b.start) return a.start < b.start;
        if (a.end != b.end) return a.end > b.end;
        return a.name < b.name;
    });
    if (!named_spans.empty()) {
        out << ", \"named_regions\": {";
        bool first_nr = true;
        for (const auto& ns : named_spans) {
            out << (first_nr ? "" : ", ") << jstr(ns.name) << ": {\"struct\": " << jstr(ns.struct_name)
                << ", \"region_idx\": " << ns.idx;
            if (ns.start != NO_HEAD) out << ", \"start\": " << ns.start << ", \"end\": " << ns.end;
            if (!ns.id.empty()) out << ", \"id\": " << jstr(ns.id);
            write_region_attrs(out, ns.attrs);
            if (opts.region_xml && ns.start != NO_HEAD) {
                bool cut = false;
                out << ", \"xml\": "
                    << jstr(build_region_xml(corpus, ns.struct_name, ns.attrs, ns.start, ns.end,
                                             opts.attrs.empty() ? corpus.attr_names() : opts.attrs, cut,
                                             opts.region_xml_tag));
                if (cut) out << ", \"xml_truncated\": true";
            }
            out << "}";
            first_nr = false;
        }
        out << "}";
    }
    // derived subtree bindings: sorted positions, their contiguous pieces, and the head
    struct SubtreeGroup { std::string name, head_id; std::vector<CorpusPos> pos; std::vector<std::pair<CorpusPos, CorpusPos>> spans; };
    std::vector<SubtreeGroup> subtree_groups;
    for (const auto& [nm, pos] : m.named_dep_subtrees) {
        if (pos.empty()) continue;
        SubtreeGroup sg{nm, "", pos, {}};
        for (CorpusPos p : pos) {
            if (!sg.spans.empty() && sg.spans.back().second + 1 == p) sg.spans.back().second = p;
            else sg.spans.emplace_back(p, p);
        }
        for (size_t t = 0; t < m.positions.size(); ++t)
            if (is_derived(t) && group_name(t + group_offset) == nm && m.positions[t] != NO_HEAD)
                sg.head_id = fragment_tok_id(corpus, m.positions[t]);
        subtree_groups.push_back(std::move(sg));
    }
    std::sort(subtree_groups.begin(), subtree_groups.end(),
              [](const SubtreeGroup& a, const SubtreeGroup& b) { return a.name < b.name; });
    out << ", \"tokens\": [";
    const auto& attr_names = opts.attrs.empty()
        ? corpus.attr_names() : opts.attrs;
    bool first_tok = true;
    for (size_t t = 0; t < m.positions.size(); ++t) {
        if (m.positions[t] == NO_HEAD || is_derived(t)) continue;
        CorpusPos span_end = (!m.span_ends.empty()) ? m.span_ends[t] : m.positions[t];
        for (CorpusPos p = m.positions[t]; p <= span_end; ++p) {
            if (!first_tok) out << ", ";
            first_tok = false;
            out << "{\"pos\": " << p;
            if (opts.fragment)
                out << ", \"id\": " << jstr(fragment_tok_id(corpus, p));
            // the query token this one matched (its place in its own side of an aligned query)
            if (!region_only) out << ", \"group\": " << t;
            for (const auto& attr_name : attr_names) {
                if (!corpus.has_attr(attr_name) || Corpus::is_internal_attr_name(attr_name)) continue;
                auto val = corpus.attr(attr_name).value_at(p);
                if (val == "_") continue;
                out << ", " << jstr(attr_name) << ": " << jstr(val);
            }
            out << "}";
        }
    }
    out << "]";
    // the query tokens of this hit: position span and name (flexicorp's hit `groups`, so a
    // UI can colour each query token; `index` is the `group` of the tokens above)
    out << ", \"groups\": [";
    {
        bool first_g = true;
        for (size_t t = 0; t < m.positions.size() && !region_only; ++t) {
            if (m.positions[t] == NO_HEAD || is_derived(t)) continue;
            CorpusPos span_end = (!m.span_ends.empty()) ? m.span_ends[t] : m.positions[t];
            out << (first_g ? "" : ", ") << "{\"index\": " << t
                << ", \"id\": " << jstr("t" + std::to_string(t + group_offset + 1))
                << ", \"name\": " << jstr(group_name(t + group_offset))
                << ", \"start\": " << m.positions[t] << ", \"end\": " << span_end << "}";
            first_g = false;
        }
        // the named regions: whole spans, by name (`region` says which structure)
        for (const auto& ns : named_spans) {
            if (ns.start == NO_HEAD) continue;
            out << (first_g ? "" : ", ") << "{\"id\": " << jstr(ns.name) << ", \"name\": " << jstr(ns.name)
                << ", \"region\": " << jstr(ns.struct_name) << ", \"start\": " << ns.start << ", \"end\": " << ns.end;
            if (!ns.id.empty()) out << ", \"region_id\": " << jstr(ns.id);
            write_region_attrs(out, ns.attrs);
            // the region's token ids (TEITOK ids when the corpus has them): a UI highlights
            // the whole region without knowing corpus positions
            out << ", \"tok_ids\": [";
            for (CorpusPos p = ns.start; p <= ns.end; ++p)
                out << (p == ns.start ? "" : ", ") << jstr(fragment_tok_id(corpus, p));
            out << "]}";
            first_g = false;
        }
        for (const auto& sg : subtree_groups) {
            out << (first_g ? "" : ", ") << "{\"id\": " << jstr(sg.name) << ", \"name\": " << jstr(sg.name)
                << ", \"region\": \"dep_subtree\", \"start\": " << sg.pos.front() << ", \"end\": " << sg.pos.back();
            if (!sg.head_id.empty()) out << ", \"region_id\": " << jstr(sg.head_id);
            out << ", \"spans\": [";
            for (size_t k = 0; k < sg.spans.size(); ++k)
                out << (k ? ", " : "") << "[" << sg.spans[k].first << ", " << sg.spans[k].second << "]";
            out << "], \"tok_ids\": [";
            for (size_t k = 0; k < sg.pos.size(); ++k) out << (k ? ", " : "") << jstr(fragment_tok_id(corpus, sg.pos[k]));
            out << "]}";
            first_g = false;
        }
    }
    out << "]";
    if (opts.fragment) {
        CorpusPos lo = 0, hi = 0;
        context_bounds(corpus, m, opts.context, opts.sentence, lo, hi);
        // tokens far apart: the runs around them, a <gap/> between (match_display.h)
        std::string frag;
        for (const auto& [a, b] : display_runs(corpus, m.matched_positions(), lo, hi))
            frag += (frag.empty() ? "" : " <gap/> ") + build_fragment(corpus, a, b, attr_names);
        out << ", \"fragment\": " << jstr(frag);
        // highlight_map (flexicorp highlight_contract): matched ids, by query token
        std::vector<std::string> all;
        std::map<size_t, std::vector<std::string>> by_group;
        for (size_t t = 0; t < m.positions.size(); ++t) {
            if (m.positions[t] == NO_HEAD) continue;
            CorpusPos span_end = (!m.span_ends.empty()) ? m.span_ends[t] : m.positions[t];
            if (is_derived(t)) continue;
            for (CorpusPos p = m.positions[t]; p <= span_end; ++p) {
                std::string id = fragment_tok_id(corpus, p);
                if (!region_only && !is_derived(t)) by_group[t + group_offset].push_back(id);
                all.push_back(std::move(id));
            }
        }
        auto id_list = [&](const std::vector<std::string>& v) {
            std::string o = "[";
            for (size_t k = 0; k < v.size(); ++k) o += (k ? ", " : "") + jstr(v[k]);
            return o + "]";
        };
        out << ", \"highlight_map\": {\"default\": {\"tok_ids\": " << id_list(all)
            << "}, \"match\": " << id_list(all) << ", \"groups\": [";
        std::vector<std::pair<std::string, std::vector<std::string>>> region_groups;
        for (const auto& ns : named_spans) {
            if (ns.start == NO_HEAD) continue;
            std::vector<std::string> ids;
            for (CorpusPos p = ns.start; p <= ns.end; ++p) ids.push_back(fragment_tok_id(corpus, p));
            region_groups.emplace_back(ns.name, std::move(ids));
        }
        for (const auto& sg : subtree_groups) {
            std::vector<std::string> ids;
            for (CorpusPos p : sg.pos) ids.push_back(fragment_tok_id(corpus, p));
            region_groups.emplace_back(sg.name, std::move(ids));
        }
        if (by_group.size() + region_groups.size() > 1 || (region_only && !region_groups.empty())) {
            bool fg = true;
            for (const auto& [name, ids] : region_groups) {
                out << (fg ? "" : ", ") << "{\"id\": " << jstr(name) << ", \"tok_ids\": " << id_list(ids) << "}";
                fg = false;
            }
            for (const auto& [t, ids] : by_group) {
                out << (fg ? "" : ", ") << "{\"id\": " << jstr(group_name(t)) << ", \"tok_ids\": " << id_list(ids) << "}";
                fg = false;
            }
        }
        out << "]}";
    }
    out << "}";
}

std::string to_query_result_json(const Corpus& corpus,
                                 const std::string& query_text,
                                 const MatchSet& ms,
                                 const QueryOptions& opts,
                                 double elapsed_ms,
                                 std::string_view extra_result_fields,
                                 size_t matches_offset) {
    std::ostringstream out;
    size_t stored = matches_offset + ms.matches.size();
    size_t start = std::max(matches_offset, std::min(opts.offset, stored));
    size_t end   = std::min(start + opts.limit, stored);
    size_t returned = end - start;

    // highlight groups are the query's tokens (their labels, else t1, t2, …); an aligned
    // query numbers its target's tokens after the source's
    std::vector<std::string> group_names;
    std::vector<bool> derived;   // per group_names slot: a derived binding (dep_subtree), not a query token
    std::vector<std::pair<std::string, std::string>> region_names;   // named region anchors: (name, structure)
    size_t source_tokens = 0;
    {
        try {
            // in the query's own language: a PML-TQ node keeps its name (n1, $v, …) whatever its
            // place in the chain pando searches
            Program prog = parse_in_dialect(query_text, opts.dialect, ParserOptions{opts.strict_quoted_strings, opts.default_attr}, &corpus);
            if (!prog.empty() && prog[0].has_query) {
                auto add = [&](const TokenQuery& q) {
                    // region anchors (`ip:<node …>`) are not query tokens: they bind a
                    // region (named_regions), and Match.positions has no slot for them
                    for (const auto& tok : q.tokens) {
                        if (tok.is_anchor()) {
                            if (!tok.name.empty()) region_names.emplace_back(tok.name, tok.anchor_region);
                            continue;
                        }
                        group_names.push_back(tok.name.empty() ? "t" + std::to_string(group_names.size() + 1) : tok.name);
                        derived.push_back(tok.is_dep_subtree);
                        if (tok.is_dep_subtree && !tok.name.empty()) region_names.emplace_back(tok.name, "dep_subtree");
                    }
                };
                add(prog[0].query);
                // `a:[…] =:X b:[…]` as pairs: a is the source, b the target
                source_tokens = ms.parallel && !prog[0].is_parallel ? 1 : group_names.size();
                if (prog[0].is_parallel) add(prog[0].target_query);
            }
        } catch (const std::exception&) {
        }
    }
    std::function<std::string(size_t)> group_name = [&](size_t t) {
        return t < group_names.size() ? group_names[t] : "t" + std::to_string(t + 1);
    };
    auto emit_debug_and_extra = [&]() {
        if (opts.debug) {
            out << ",\n    \"debug\": {\n";
            out << "      \"corpus_size\": " << corpus.size() << ",\n";
            out << "      \"has_deps\": " << (corpus.has_deps() ? "true" : "false") << ",\n";
            out << "      \"elapsed_ms\": " << elapsed_ms << ",\n";
            out << "      \"plan_path\": " << jstr(ms.plan_path) << ",\n";
            out << "      \"seed_token\": " << ms.seed_token << ",\n";
            out << "      \"cardinalities\": [";
            for (size_t i = 0; i < ms.cardinalities.size(); ++i) {
                if (i > 0) out << ", ";
                out << ms.cardinalities[i];
            }
            out << "]\n    }";
        }
        if (!extra_result_fields.empty()) out << ",\n    " << extra_result_fields;
        if (!ms.warnings.empty()) {   // only when there are any: the result shape is otherwise unchanged
            out << ",\n    \"warnings\": [";
            for (size_t i = 0; i < ms.warnings.size(); ++i) out << (i ? ", " : "") << jstr(ms.warnings[i]);
            out << "]";
        }
        out << "\n  }\n}\n";
    };

    // `a:[…] with b:[…] :: a.x = b.x`: aligned pairs (source, target), paged by pair in
    // corpus order of the source hit (as execute_parallel sorts them). page.total counts
    // pairs; total_sources the distinct source hits among them.
    if (ms.parallel && (opts.group_by_source || !ms.unpaired_sources.empty())) {
        // `with?` and/or rows per source: the pairs and the unpaired sources in the order of the source hits
        struct Entry { const Match* src; const Match* tgt; };   // tgt null: a source without a partner
        std::vector<Entry> entries;
        entries.reserve(ms.parallel_matches.size() + ms.unpaired_sources.size());
        auto src_before = [](const Match& a, const Match& b) {
            if (a.first_pos() != b.first_pos()) return a.first_pos() < b.first_pos();
            return a.last_pos() < b.last_pos();
        };
        size_t pi = 0, ui = 0;
        while (pi < ms.parallel_matches.size() || ui < ms.unpaired_sources.size()) {
            const bool take_unpaired = ui < ms.unpaired_sources.size()
                && (pi >= ms.parallel_matches.size() || src_before(ms.unpaired_sources[ui], ms.parallel_matches[pi].first));
            if (take_unpaired) entries.push_back({&ms.unpaired_sources[ui++], nullptr});
            else { entries.push_back({&ms.parallel_matches[pi].first, &ms.parallel_matches[pi].second}); ++pi; }
        }
        auto same_src = [](const Match& a, const Match& b) {
            return a.positions == b.positions && a.span_ends == b.span_ends;
        };
        // rows: consecutive entries of one source
        std::vector<std::pair<size_t, size_t>> rows;   // [first entry, last entry + 1)
        for (size_t i = 0; i < entries.size(); ++i)
            if (i == 0 || !same_src(*entries[i].src, *entries[i - 1].src)) rows.emplace_back(i, i + 1);
            else rows.back().second = i + 1;
        const size_t unit_total = opts.group_by_source ? rows.size() : entries.size();
        const size_t pstart = std::min(opts.offset, unit_total);
        const size_t pend = opts.limit == 0 ? unit_total : std::min(pstart + opts.limit, unit_total);
        out << "{\n  \"ok\": true,\n  \"backend\": \"pando\",\n  \"operation\": \"query\",\n";
        out << "  \"last_command\": \"query\",\n  \"result\": {\n    \"parallel\": true,\n";
        out << "    \"query\": {\"language\": " << jstr(query_language_name(opts.dialect)) << ", \"text\": " << jstr(query_text) << "},\n";
        out << "    \"page\": {\"start\": " << pstart << ", \"size\": " << opts.limit
            << ", \"returned\": " << (pend - pstart) << ", \"total\": " << unit_total
            << ", \"total_pairs\": " << ms.parallel_matches.size() << ", \"total_sources\": " << rows.size()
            << ", \"unpaired_sources\": " << ms.unpaired_sources.size()
            << ", \"group\": " << (opts.group_by_source ? "\"source\"" : "null")
            << ", \"total_exact\": " << (ms.total_exact ? "true" : "false") << "},\n";
        out << "    \"hits\": [],\n";
        if (opts.group_by_source) {
            out << "    \"rows\": [\n";
            for (size_t r = pstart; r < pend; ++r) {
                if (r > pstart) out << ",\n";
                const Match& src = *entries[rows[r].first].src;
                auto doc_s = lookup_doc_id(corpus, src.first_pos());
                size_t partners = 0;
                for (size_t e = rows[r].first; e < rows[r].second; ++e) partners += entries[e].tgt ? 1 : 0;
                out << "      {\"row_index\": " << r << ", \"partner_count\": " << partners
                    << ", \"source_text_id\": " << (doc_s.empty() ? "null" : jstr(doc_s)) << ",\n       \"source\":\n";
                emit_hit_json(out, corpus, src, opts, group_name, 0);
                out << ",\n       \"partners\": [\n";
                bool first_p = true;
                for (size_t e = rows[r].first; e < rows[r].second; ++e) {
                    if (!entries[e].tgt) continue;
                    if (!first_p) out << ",\n";
                    first_p = false;
                    emit_hit_json(out, corpus, *entries[e].tgt, opts, group_name, source_tokens);
                }
                out << "\n       ]}";
            }
            out << "\n    ]";
        } else {
            out << "    \"pairs\": [\n";
            for (size_t i = pstart; i < pend; ++i) {
                const Entry& en = entries[i];
                if (i > pstart) out << ",\n";
                auto doc_s = lookup_doc_id(corpus, en.src->first_pos());
                out << "      {\"aligned\": " << (en.tgt ? "true" : "false")
                    << ", \"alignment\": {\"kind\": \"with?\", \"pair_index\": " << i << "},\n       \"source\":\n";
                emit_hit_json(out, corpus, *en.src, opts, group_name, 0);
                out << ",\n       \"target\":";
                if (en.tgt) { out << "\n"; emit_hit_json(out, corpus, *en.tgt, opts, group_name, source_tokens); }
                else out << " null";
                auto doc_t = en.tgt ? lookup_doc_id(corpus, en.tgt->first_pos()) : std::string();
                out << ",\n       \"source_text_id\": " << (doc_s.empty() ? "null" : jstr(doc_s))
                    << ", \"target_text_id\": " << (doc_t.empty() ? "null" : jstr(doc_t)) << "}";
            }
            out << "\n    ]";
        }
        if (group_names.size() > 1) {
            out << ",\n    \"legend\": [";
            for (size_t t = 0; t < group_names.size(); ++t)
                out << (t ? ", " : "") << "{\"id\": " << jstr(group_names[t]) << ", \"name\": " << jstr(group_names[t])
                    << ", \"side\": " << (t < source_tokens ? "\"source\"" : "\"target\"") << "}";
            out << "]";
        }
        emit_debug_and_extra();
        if (opts.subcorpus) return with_subcorpus_member(out.str(), *opts.subcorpus);
        return out.str();
    }

    if (ms.parallel) {
        const auto& pm = ms.parallel_matches;
        const size_t pstart = std::min(opts.offset, pm.size());
        const size_t pend = opts.limit == 0 ? pm.size() : std::min(pstart + opts.limit, pm.size());
        // the pairs held may be the page's alone (the class join): the total and the sources are then counted there
        const size_t total = std::max(ms.total_count, pm.size());
        size_t sources = 0;
        if (pm.size() < total && ms.pair_sources > 0) {
            sources = ms.pair_sources;
        } else {
            for (size_t i = 0; i < pm.size(); ++i)
                if (i == 0 || pm[i].first.positions != pm[i - 1].first.positions
                    || pm[i].first.span_ends != pm[i - 1].first.span_ends) ++sources;
        }
        out << "{\n  \"ok\": true,\n  \"backend\": \"pando\",\n  \"operation\": \"query\",\n";
        out << "  \"last_command\": \"query\",\n  \"result\": {\n    \"parallel\": true,\n";
        out << "    \"query\": {\"language\": " << jstr(query_language_name(opts.dialect)) << ", \"text\": " << jstr(query_text) << "},\n";
        out << "    \"page\": {\"start\": " << pstart << ", \"size\": " << opts.limit
            << ", \"returned\": " << (pend - pstart) << ", \"total\": " << total
            << ", \"returned_pairs\": " << (pend - pstart) << ", \"total_pairs\": " << total
            << ", \"total_sources\": " << sources
            << ", \"total_exact\": " << (ms.total_exact ? "true" : "false") << "},\n";
        out << "    \"hits\": [],\n    \"pairs\": [\n";
        for (size_t i = pstart; i < pend; ++i) {
            const auto& [src, tgt] = pm[i];
            if (i > pstart) out << ",\n";
            auto doc_s = lookup_doc_id(corpus, src.first_pos());
            auto doc_t = lookup_doc_id(corpus, tgt.first_pos());
            out << "      {\"aligned\": true, \"alignment\": {\"kind\": \"with\", \"pair_index\": " << i << "},\n";
            out << "       \"source\":\n";
            emit_hit_json(out, corpus, src, opts, group_name, 0);
            out << ",\n       \"target\":\n";
            emit_hit_json(out, corpus, tgt, opts, group_name, source_tokens);
            out << ",\n       \"source_text_id\": " << (doc_s.empty() ? "null" : jstr(doc_s))
                << ", \"target_text_id\": " << (doc_t.empty() ? "null" : jstr(doc_t)) << "}";
        }
        out << "\n    ]";
        if (group_names.size() > 1) {
            out << ",\n    \"legend\": [";
            for (size_t t = 0; t < group_names.size(); ++t)
                out << (t ? ", " : "") << "{\"id\": " << jstr(group_names[t]) << ", \"name\": " << jstr(group_names[t])
                    << ", \"side\": " << (t < source_tokens ? "\"source\"" : "\"target\"") << "}";
            out << "]";
        }
        emit_debug_and_extra();
        if (opts.subcorpus) return with_subcorpus_member(out.str(), *opts.subcorpus);
        return out.str();
    }

    out << "{\n";
    out << "  \"ok\": true,\n";
    out << "  \"backend\": \"pando\",\n";
    out << "  \"operation\": \"query\",\n";
    out << "  \"last_command\": \"query\",\n";
    out << "  \"result\": {\n";
    out << "    \"query\": {\"language\": " << jstr(query_language_name(opts.dialect)) << ", \"text\": " << jstr(query_text) << "},\n";
    out << "    \"page\": {\"start\": " << start << ", \"size\": " << opts.limit
        << ", \"returned\": " << returned << ", \"total\": " << ms.total_count
        << ", \"total_exact\": " << (ms.total_exact ? "true" : "false") << "},\n";
    out << "    \"hits\": [\n";

    size_t real_tokens = 0;
    for (size_t t = 0; t < group_names.size(); ++t) real_tokens += (t < derived.size() && derived[t]) ? 0 : 1;
    for (size_t i = start; i < end; ++i) {
        if (i > start) out << ",\n";
        emit_hit_json(out, corpus, ms.matches[i - matches_offset], opts, group_name, 0,
                      real_tokens == 0 && !region_names.empty(), &derived);
    }
    out << "\n    ]";
    // the query's tokens (as flexicorp's result `groups`: index, positional id, name)
    out << ",\n    \"groups\": [";
    bool first_rg = true;
    for (size_t t = 0; t < group_names.size(); ++t) {
        if (t < derived.size() && derived[t]) continue;
        out << (first_rg ? "" : ", ") << "{\"index\": " << t << ", \"id\": " << jstr("t" + std::to_string(t + 1))
            << ", \"name\": " << jstr(group_names[t]) << "}";
        first_rg = false;
    }
    // named region anchors and derived bindings: their hits carry the whole span under this name
    for (size_t k = 0; k < region_names.size(); ++k)
        out << ((first_rg && k == 0) ? "" : ", ") << "{\"id\": " << jstr(region_names[k].first)
            << ", \"name\": " << jstr(region_names[k].first) << ", \"region\": " << jstr(region_names[k].second) << "}";
    out << "]";
    if (opts.fragment && real_tokens + region_names.size() > 1) {
        out << ",\n    \"legend\": [";
        bool fl = true;
        for (const auto& [name, st] : region_names) {
            out << (fl ? "" : ", ") << "{\"id\": " << jstr(name) << ", \"name\": " << jstr(name) << "}";
            fl = false;
        }
        for (size_t t = 0; t < group_names.size(); ++t) {
            if (t < derived.size() && derived[t]) continue;
            out << (fl ? "" : ", ") << "{\"id\": " << jstr(group_names[t]) << ", \"name\": " << jstr(group_names[t]) << "}";
            fl = false;
        }
        out << "]";
    }

    emit_debug_and_extra();
    if (opts.subcorpus) return with_subcorpus_member(out.str(), *opts.subcorpus);
    return out.str();
}

std::string to_info_json(const Corpus& corpus, std::string_view operation,
                         std::string_view extra_result_fields) {
    std::ostringstream out;
    out << "{\n  \"ok\": true,\n  \"operation\": " << jstr(operation) << ",\n";
    out << "  \"result\": {\n";
    out << "    \"name\": " << jstr(corpus_json_name(corpus)) << ",\n";
    out << "    \"path\": " << jstr(corpus.dir()) << ",\n";
    const CorpusPos ntok = corpus.size();
    out << "    \"size\": " << ntok << ",\n";
    out << "    \"tokens\": " << ntok << ",\n";
    out << "    \"has_deps\": " << (corpus.has_deps() ? "true" : "false") << ",\n";
    out << "    \"attributes\": [";
    const auto& names = corpus.attr_names();
    for (size_t i = 0; i < names.size(); ++i) {
        if (i > 0) out << ", ";
        out << "{\"name\": " << jstr(names[i])
            << ", \"vocab\": " << corpus.attr(names[i]).lexicon().size() << "}";
    }
    out << "],\n";

    const auto& s_names = corpus.structure_names();
    size_t total_regions = 0;
    for (const auto& sn : s_names)
        total_regions += corpus.structure(sn).region_count();

    out << "    \"total_regions\": " << total_regions << ",\n";
    out << "    \"structures\": [";
    for (size_t i = 0; i < s_names.size(); ++i) {
        if (i > 0) out << ", ";
        const std::string& sn = s_names[i];
        const auto& sa = corpus.structure(sn);
        out << "{\"name\": " << jstr(sn)
            << ", \"regions\": " << sa.region_count()
            << ", \"has_values\": " << (sa.has_values() ? "true" : "false");
        const auto& ra = sa.region_attr_names();
        if (!ra.empty()) {
            out << ", \"attrs\": [";
            for (size_t j = 0; j < ra.size(); ++j) {
                if (j > 0) out << ", ";
                out << jstr(ra[j]);
            }
            out << "]";
        }
        out << ", \"region_attrs\": [";
        for (size_t j = 0; j < ra.size(); ++j) {
            if (j > 0) out << ", ";
            out << "{\"name\": " << jstr(ra[j])
                << ", \"vocab\": " << region_attr_vocab(corpus, sa, sn, ra[j]) << "}";
        }
        out << "]";
        if (corpus.is_nested(sn))     out << ", \"nested\": true";
        if (corpus.is_overlapping(sn)) out << ", \"overlapping\": true";
        if (corpus.is_zerowidth(sn))   out << ", \"zerowidth\": true";
        out << "}";
    }
    out << "],\n";

    out << "    \"region_attrs\": [";
    const auto& flat_ra = corpus.region_attr_names();
    for (size_t i = 0; i < flat_ra.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(flat_ra[i]);
    }
    out << "],\n";
    out << "    \"multivalue\": [";
    const auto& mv = corpus.multivalue_attrs();
    for (size_t i = 0; i < mv.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(mv[i]);
    }
    out << "],\n";
    out << "    \"kv_pipe\": [";
    const auto& kvp = corpus.kv_pipe_attrs();
    for (size_t i = 0; i < kvp.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(kvp[i]);
    }
    out << "],\n";
    out << "    \"numeric\": [";
    const auto& nums = corpus.numeric_attrs();
    for (size_t i = 0; i < nums.size(); ++i) {
        if (i > 0) out << ", ";
        out << jstr(nums[i]);
    }
    out << "],\n";
    out << "    \"pando\": {" << build_json_fields() << "},\n";
    out << "    \"index\": {" << index_status_json_fields(corpus) << "}";
    if (!extra_result_fields.empty()) out << ",\n    " << extra_result_fields;
    out << "\n  }\n}\n";
    return out.str();
}

std::string index_identity_json_fields(const Corpus& corpus) {
    auto opt_str = [](const std::string& v) { return v.empty() ? std::string("null") : jstr(v); };
    const std::string root = IndexPublish::root_of(corpus.dir());
    std::string current;
    bool is_current = true;
    if (!root.empty()) {
        current = IndexPublish::current_version(root);
        is_current = current == corpus.dir();
    }
    // on disk now (a rebuild in place, or a newer published version, changes it)
    const std::string disk_id = IndexPublish::read_index_id(root.empty() ? corpus.dir() : current);
    const std::string id = corpus.info().index_id;
    const bool changed = !root.empty() ? !is_current : (!id.empty() && disk_id != id);
    return "\"index_id\": " + opt_str(id) + ", \"index_identity\": " + jstr(corpus.index_identity())
        + ", \"index_dir\": " + jstr(corpus.dir()) + ", \"published_root\": " + opt_str(root)
        + ", \"current_version\": " + opt_str(current)
        + ", \"newer_on_disk\": " + (changed ? "true" : "false");
}

std::string index_status_json_fields(const Corpus& corpus) {
    namespace fs = std::filesystem;
    std::ostringstream out;
    auto opt_str = [](const std::string& v) { return v.empty() ? std::string("null") : jstr(v); };
    const CorpusInfo& ci = corpus.info();
    out << "\"indexed_with\": " << opt_str(ci.indexed_with)
        << ", \"upgraded_with\": " << opt_str(ci.upgraded_with)
        << ", \"layout_version\": " << ci.layout_version;
    std::error_code ec;
    auto exists = [&](const std::string& p) { return fs::exists(p, ec); };
    out << ", " << index_identity_json_fields(corpus);

    // what the directory holds (index profile): plain / packed forms, sizes
    {
        uint64_t bytes = 0;
        for (const auto& e : fs::directory_iterator(corpus.dir(), ec)) {
            std::error_code ec2;
            if (e.is_regular_file(ec2)) bytes += e.file_size(ec2);
        }
        char bpt[32];
        std::snprintf(bpt, sizeof bpt, "%.1f",
                      corpus.size() > 0 ? static_cast<double>(bytes) / static_cast<double>(corpus.size()) : 0.0);
        out << ", \"disk_bytes\": " << bytes << ", \"bytes_per_token\": " << bpt;
        auto form = [&](const std::string& base, const char* plain, const char* packed) -> const char* {
            const bool p = exists(base + plain), k = exists(base + packed);
            return p && k ? "both" : p ? "plain" : k ? "packed" : "none";
        };
        out << ", \"attrs\": [";
        bool f = true;
        for (const auto& name : corpus.attr_names()) {
            const std::string base = corpus.dir() + "/" + name;
            out << (f ? "" : ", ") << "{\"attr\": " << jstr(name) << ", \"dat\": \"" << form(base, ".dat", ".dat.pk")
                << "\", \"rev\": \"" << form(base, ".rev", ".rev.pfb") << "\"}";
            f = false;
        }
        out << "], \"head_attrs\": [";
        f = true;
        for (const auto& a : ci.head_attrs) {
            out << (f ? "" : ", ") << jstr(a);
            f = false;
        }
        out << "], \"dep_files\": [";
        f = true;
        for (const char* d : {"dep.head", "dep.head_rel", "dep.head_rel8", "dep.euler_in", "dep.euler_out"})
            if (exists(corpus.dir() + "/" + d)) {
                out << (f ? "" : ", ") << jstr(d);
                f = false;
            }
        out << "]";
    }

    // attribute bitmaps: the --bitmaps auto candidates plus any attribute with a .bm file
    out << ", \"bitmaps\": [";
    bool first = true;
    for (const auto& name : corpus.attr_names()) {
        if (corpus.is_multivalue(name)) continue;
        const auto& pa = corpus.attr(name);
        const bool present = exists(BitmapIndex::idx_path(pa.base_path()));
        if (!present && pa.lexicon().size() > BitmapIndex::kAutoMaxValues) continue;
        BitmapIndex bi;
        const char* st = !present ? "missing" : (bi.open(pa, corpus.size()) ? "ok" : "stale");
        out << (first ? "" : ", ") << "{\"attr\": " << jstr(name) << ", \"values\": "
            << pa.lexicon().size() << ", \"status\": \"" << st << "\"}";
        first = false;
    }
    out << "]";

    out << ", \"structure_bitmaps\": [";
    first = true;
    for (const auto& name : corpus.structure_names()) {
        if (corpus.is_nested(name) || corpus.is_overlapping(name) || corpus.is_zerowidth(name)) continue;
        const std::string base = BitmapIndex::structure_base(corpus.dir(), name);
        const bool present = exists(BitmapIndex::idx_path(base));
        BitmapIndex bi;
        const char* st = !present ? "missing" : (bi.open_structure(base, corpus.size()) ? "ok" : "stale");
        out << (first ? "" : ", ") << "{\"struct\": " << jstr(name) << ", \"status\": \"" << st << "\"}";
        first = false;
    }
    out << "]";

    // edge postings: every dep.pair.<H>.<C>.rev in the directory
    out << ", \"dep_pairs\": [";
    first = true;
    if (corpus.has_deps()) {
        std::vector<std::pair<std::string, std::string>> pairs;
        for (const auto& e : fs::directory_iterator(corpus.dir(), ec)) {
            const std::string fn = e.path().filename().string();
            const std::string pre = "dep.pair.", suf = ".rev";
            if (fn.rfind(pre, 0) != 0 || fn.size() <= pre.size() + suf.size()
                || fn.compare(fn.size() - suf.size(), suf.size(), suf) != 0)
                continue;
            const std::string mid = fn.substr(pre.size(), fn.size() - pre.size() - suf.size());
            const size_t dot = mid.find('.');
            if (dot == std::string::npos) continue;
            pairs.emplace_back(mid.substr(0, dot), mid.substr(dot + 1));
        }
        std::sort(pairs.begin(), pairs.end());
        for (const auto& [h, c] : pairs) {
            DepPairIndex di;
            const bool ok = di.open(corpus, h, c);
            out << (first ? "" : ", ") << "{\"head\": " << jstr(h) << ", \"child\": " << jstr(c)
                << ", \"status\": \"" << (ok ? "ok" : "stale") << "\"}";
            first = false;
        }
    }
    out << "]";
    out << ", \"dep_head_rel\": "
        << (corpus.has_deps() ? (static_cast<bool>(corpus.deps().head_rel_data()) ? "true" : "false") : "null");

    size_t fold_ok = 0, fold_missing = 0;
    const FoldMode modes[] = {FoldMode::Lower, FoldMode::NoAccents, FoldMode::LowerNoAccents};
    for (const auto& name : corpus.attr_names()) {
        if (corpus.is_multivalue(name)) continue;
        const auto& pa = corpus.attr(name);
        for (auto m : modes) {
            FoldIndex fi;
            if (fi.open(pa.base_path(), m, pa.lexicon().size())) ++fold_ok;
            else ++fold_missing;
        }
    }
    out << ", \"fold_indexes\": {\"ok\": " << fold_ok << ", \"missing\": " << fold_missing << "}";
    return out.str();
}

std::string to_values_json(const Corpus& corpus, const std::string& attr_name, size_t limit) {
    std::ostringstream out;
    if (Corpus::is_internal_attr_name(attr_name)) return "";   // head#A: storage only

    // Try positional attribute first
    if (corpus.has_attr(attr_name)) {
        const auto& pa = corpus.attr(attr_name);
        bool is_mv = corpus.is_multivalue(attr_name);
        std::vector<std::pair<std::string, size_t>> entries = positional_attr_show_values_mv(pa, is_mv);

        size_t cap = (limit > 0) ? std::min(entries.size(), limit) : entries.size();
        out << "{\n  \"ok\": true,\n  \"operation\": \"values\",\n";
        out << "  \"result\": {\n";
        out << "    \"attr\": " << jstr(attr_name) << ",\n";
        out << "    \"type\": \"positional\",\n";
        out << "    \"unique\": " << entries.size() << ",\n";
        out << "    \"returned\": " << cap << ",\n";
        out << "    \"values\": [\n";
        for (size_t i = 0; i < cap; ++i) {
            if (i > 0) out << ",\n";
            out << "      {\"value\": " << jstr(entries[i].first)
                << ", \"count\": " << entries[i].second << "}";
        }
        out << "\n    ]\n  }\n}\n";
        return out.str();
    }

    // Try region attribute: split text_genre → struct "text", attr "genre"
    auto us = attr_name.find('_');
    if (us != std::string::npos) {
        std::string struct_name = attr_name.substr(0, us);
        std::string region_attr = attr_name.substr(us + 1);
        if (corpus.has_structure(struct_name)) {
            const auto& sa = corpus.structure(struct_name);
            auto rkey = resolve_region_attr_key(sa, struct_name, region_attr);
            if (rkey) {
                bool is_mv = corpus.is_multivalue(attr_name);
                std::vector<std::pair<std::string, size_t>> entries =
                    region_attr_show_values_mv(sa, *rkey, is_mv);

                size_t cap = (limit > 0) ? std::min(entries.size(), limit) : entries.size();
                out << "{\n  \"ok\": true,\n  \"operation\": \"values\",\n";
                out << "  \"result\": {\n";
                out << "    \"attr\": " << jstr(attr_name) << ",\n";
                out << "    \"type\": \"region\",\n";
                out << "    \"structure\": " << jstr(struct_name) << ",\n";
                out << "    \"region_attr\": " << jstr(region_attr) << ",\n";
                out << "    \"unique\": " << entries.size() << ",\n";
                out << "    \"returned\": " << cap << ",\n";
                out << "    \"values\": [\n";
                for (size_t i = 0; i < cap; ++i) {
                    if (i > 0) out << ",\n";
                    out << "      {\"value\": " << jstr(entries[i].first)
                        << ", \"count\": " << entries[i].second << "}";
                }
                out << "\n    ]\n  }\n}\n";
                return out.str();
            }
        }
    }

    return {};  // not found
}

std::string to_regions_json(const Corpus& corpus, const std::string& type_name, size_t limit) {
    if (!corpus.has_structure(type_name)) return {};

    const auto& sa = corpus.structure(type_name);
    const auto& ra_names = sa.region_attr_names();
    size_t n = sa.region_count();
    size_t cap = (limit > 0) ? std::min(n, limit) : n;

    std::ostringstream out;
    out << "{\n  \"ok\": true,\n  \"operation\": \"regions\",\n";
    out << "  \"result\": {\n";
    out << "    \"type\": " << jstr(type_name) << ",\n";
    out << "    \"total\": " << n << ",\n";
    out << "    \"returned\": " << cap << ",\n";
    out << "    \"regions\": [\n";
    for (size_t i = 0; i < cap; ++i) {
        Region rgn = sa.get(i);
        if (i > 0) out << ",\n";
        out << "      {\"index\": " << i
            << ", \"start\": " << rgn.start
            << ", \"end\": " << rgn.end
            << ", \"tokens\": " << (rgn.end - rgn.start + 1);
        for (const auto& attr : ra_names) {
            std::string_view v = sa.region_value(attr, i);
            out << ", " << jstr(type_name + "_" + attr) << ": " << jstr(std::string(v));
        }
        out << "}";
    }
    out << "\n    ]\n  }\n}\n";
    return out.str();
}

} // namespace pando
