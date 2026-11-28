#pragma once

#include <mutex>

#include "core/types.h"
#include "index/positional_attr.h"
#include "index/structural_attr.h"
#include "index/dependency_index.h"
#include "index/relation_decl.h"
#include "index/relation_layer.h"
#include <string>
#include <unordered_map>
#include <vector>
#include <memory>

namespace pando {

struct CorpusInfo {
    CorpusPos size = 0;
    std::vector<std::string> positional_attrs;
    std::vector<std::string> structural_attrs;
    std::vector<std::string> region_attrs;   // e.g. "text_id", "text_year" (#8)
    std::string default_within;              // e.g. "text" (#9); empty = none

    // Structure mode metadata (SM-ROAD-1): per-type flags for non-flat structures.
    // A type listed here has the declared (or auto-detected) property.
    std::vector<std::string> nested_structs;      // e.g. "syn"
    std::vector<std::string> overlapping_structs;  // e.g. "entity","error"
    std::vector<std::string> zerowidth_structs;    // e.g. "trace","pause"

    // RG-5f: Attributes declared as pipe-separated multivalue.
    std::vector<std::string> multivalue_attrs;       // e.g. "wsd","vowels"

    // Positional attrs whose `|` separates Key=Val pairs (UD feats-style), not MV alternates.
    std::vector<std::string> kv_pipe_attrs;          // e.g. "feats"

    // Attributes declared numeric (token attributes, region attributes as s_len): their <, <=, >, >=
    // compare as numbers when both sides are numbers (core/numeric_value.h), else as strings.
    std::vector<std::string> numeric_attrs;          // e.g. "s_len","score"

    // REQ-TOKEN-GROUPS: structural names routed to standoff (no .rgn index).
    std::vector<std::string> token_group_structs;

    // Head attributes (HeadAttr, `head_attrs=A,B`): the attributes A that have a
    // `head#A` (A of the token's dependency head). Storage only: not listed with
    // the positional attributes, not nameable in queries; the executor reads
    // [P] > [C] through them.
    std::vector<std::string> head_attrs;

    // Relation layers (`relation.<name>=pointer,functional,…`; relation_decl.h): their declared and measured
    // properties. The basic tree is `head`, measured by `pando-index --upgrade`.
    std::vector<RelationDecl> relations;

    // Build identity of the pando-index that built the index / last ran --upgrade
    // (build_string(); empty for indexes from before this was recorded).
    std::string indexed_with;
    std::string upgraded_with;
    // A new id for every build and every --upgrade (IndexPublish): hosts compare
    // it to notice that the corpus changed. Empty for older indexes.
    std::string index_id;
    /// corpus.info `layout_version=` (index_layout.h); 1 when the line is missing
    int layout_version = 1;
};

// Phase A: in-memory representation of one record from `groups/<struct>.jsonl`.
// `spans` lists the disjoint sub-spans (insertion order); `props` carries
// declared prop attrs captured at annotation time. `first`/`last` is the
// envelope (used for doc-order iteration and KWIC context windows).
struct GroupRecord {
    std::string gid;
    CorpusPos first = 0;
    CorpusPos last  = 0;
    std::vector<std::pair<CorpusPos, CorpusPos>> spans;
    std::vector<std::pair<std::string, std::string>> props;
};

class GroupIndex {
public:
    void load(const std::string& path);
    const std::vector<GroupRecord>& records() const { return records_; }
    bool loaded() const { return loaded_; }
private:
    std::vector<GroupRecord> records_;
    bool loaded_ = false;
};

// Loads and provides access to all indexes for a corpus directory.
class Corpus {
public:
    /// Load main index from `dir`. Optional `overlay_dirs` are stand-off mini-indices (from
    /// `pando-index --overlay-index`); their attributes and token-group structs are merged
    /// with names prefixed `overlay-<layer>-…` (see USER-OVERLAY-ANNOTATIONS.md).
    void open(const std::string& dir, bool preload = false,
              const std::vector<std::string>& overlay_dirs = {});

    CorpusPos size() const { return info_.size; }

    // Positional attributes
    const PositionalAttr& attr(const std::string& name) const;
    bool has_attr(const std::string& name) const;
    const std::vector<std::string>& attr_names() const { return info_.positional_attrs; }
    /// Opened head attributes (`head#A`, see CorpusInfo::head_attrs): open like any
    /// positional attribute (attr / has_attr), but not among attr_names().
    const std::vector<std::string>& head_attr_names() const { return head_attr_names_; }
    /// A name users cannot give: an internal head attribute (`head#…`).
    static bool is_internal_attr_name(const std::string& name) { return name.rfind("head#", 0) == 0; }

    // Structural attributes
    const StructuralAttr& structure(const std::string& name) const;
    bool has_structure(const std::string& name) const;
    const std::vector<std::string>& structure_names() const { return info_.structural_attrs; }
    const std::vector<std::string>& region_attr_names() const { return info_.region_attrs; }
    const std::string& default_within() const { return info_.default_within; }

    // Structure mode queries (SM-ROAD-1)
    bool is_nested(const std::string& name) const;
    bool is_overlapping(const std::string& name) const;
    bool is_zerowidth(const std::string& name) const;

    // RG-5f: multivalue attribute queries
    bool is_multivalue(const std::string& name) const;
    const std::vector<std::string>& multivalue_attrs() const { return info_.multivalue_attrs; }

    // Key=Val pipe fields (UD-style `feats`; `|` joins pairs, not MV senses)
    bool is_kv_pipe(const std::string& name) const;
    const std::vector<std::string>& kv_pipe_attrs() const { return info_.kv_pipe_attrs; }

    // Numeric fields (`numeric=`): ordering comparisons as numbers when both sides are numbers
    bool is_numeric(const std::string& name) const;
    const std::vector<std::string>& numeric_attrs() const { return info_.numeric_attrs; }

    // Relation layers (relation_decl.h): all of them, or one by name (nullptr when the index has none of that name)
    const std::vector<RelationDecl>& relations() const { return info_.relations; }
    // A relation layer's edges (relation_layer.h); nullptr when the index has no such layer
    const RelationLayer* relation_layer(const std::string& name) const {
        auto it = layers_.find(name);
        return it == layers_.end() ? nullptr : it->second.get();
    }
    const RelationDecl* relation(const std::string& name) const {
        for (const auto& r : info_.relations)
            if (r.name == name) return &r;
        return nullptr;
    }

    // REQ-TOKEN-GROUPS: token-group structs are non-contiguous standoff annotations
    // and must be rejected by operators that assume contiguous regions.
    bool is_token_group(const std::string& name) const {
        for (const auto& s : info_.token_group_structs)
            if (s == name) return true;
        return false;
    }
    const std::vector<std::string>& token_group_structs() const { return info_.token_group_structs; }

    // Lazily loaded `groups/<struct>.jsonl` sidecar (Phase A) — exposes the
    // disjoint sub-spans + props of every group, indexed by doc order.
    const GroupIndex& group_index(const std::string& name) const;

    // Dependency index (may be absent for CWB-imported corpora)
    bool has_deps() const { return has_deps_; }
    const DependencyIndex& deps() const { return deps_; }

    /// The index directory, symlinks resolved at open (a corpus opened through
    /// ROOT/current keeps reading that version when `current` moves on).
    const std::string& dir() const { return dir_; }
    /// The path open() was given (before resolving symlinks).
    const std::string& opened_as() const { return opened_as_; }
    /// Overlays merged at open, in order: (layer id, overlay directory).
    const std::vector<std::pair<std::string, std::string>>& overlays() const { return overlays_; }
    /// corpus.info index_id, or for older indexes `info:<mtime>:<size>` of corpus.info.
    std::string index_identity() const;
    /// Name for /info and `show info`: the directory's name without `_idx`; for
    /// a published root (ROOT/current, ROOT/versions/<id>) the root's name.
    std::string display_name() const;
    const CorpusInfo& info() const { return info_; }

    /// Regex id sets — the lexicon ids a pattern matches — shared by every query
    /// on this corpus, so a pattern's lexicon scan runs once and not again for the
    /// page, the background total, the sort, the next page… (LRU, bounded by
    /// PANDO_IDSET_CACHE_IDS ids in total, default 8M = 32 MB). Thread-safe.
    using IdSet = std::vector<int32_t>;
    std::shared_ptr<const IdSet> cached_id_set(const std::string& key) const;
    void cache_id_set(const std::string& key, std::shared_ptr<const IdSet> ids) const;

private:
    std::string dir_;
    std::string opened_as_;
    std::vector<std::string> head_attr_names_;
    CorpusInfo info_;
    std::unordered_map<std::string, std::unique_ptr<PositionalAttr>> attrs_;
    std::unordered_map<std::string, std::unique_ptr<StructuralAttr>> structs_;
    DependencyIndex deps_;
    bool has_deps_ = false;
    std::unordered_map<std::string, std::unique_ptr<RelationLayer>> layers_;   // relation layers (relation_layer.h)
    // loaded on first use; queries run concurrently on one Corpus (pando-server,
    // ServerApi), so the map is guarded (entries are never removed: references stay valid)
    mutable std::unordered_map<std::string, std::unique_ptr<GroupIndex>> group_indexes_;
    mutable std::unique_ptr<std::mutex> group_mu_ = std::make_unique<std::mutex>();
    struct IdSetCache;
    std::shared_ptr<IdSetCache> id_sets_;
    /// Merged overlay token-group name → path to `groups/<orig>.jsonl` in overlay dir.
    std::unordered_map<std::string, std::string> group_index_path_override_;
    std::vector<std::pair<std::string, std::string>> overlays_;
    // `tuid` / `*_tuid` attributes without a relation declaration: declared as equivalence layers (corpus.cpp)
    void add_implicit_tuid_layers();
};

/// Overlay indexes kept next to a main index, in `<index_dir>/overlays/<layer>/` (each built by
/// `pando-index --overlay-index` and holding overlay.info and corpus.info), sorted by name. An
/// overlay whose size differs from the main index, or that is older than the main index's
/// corpus.info (the corpus was reindexed, so its positions no longer apply), is left out and
/// reported in `skipped` as "<dir>: <reason>".
std::vector<std::string> discover_overlays(const std::string& index_dir,
                                           std::vector<std::string>* skipped = nullptr);

} // namespace pando
