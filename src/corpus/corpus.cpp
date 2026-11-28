#include "corpus/corpus.h"
#include "corpus/index_layout.h"
#include "core/build_info.h"
#include <algorithm>
#include <cstdlib>
#include <list>
#include <filesystem>
#include <sys/stat.h>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <iostream>
#include <unordered_set>

namespace pando {

// Minimal JSON-like parser for corpus.info (avoids external dependency).
// Format:  key=value lines, with list values comma-separated.
static CorpusInfo read_info(const std::string& path) {
    CorpusInfo info;
    std::ifstream in(path);
    if (!in) throw std::runtime_error("Cannot open " + path);

    std::string line;
    while (std::getline(in, line)) {
        if (line.empty() || line[0] == '#') continue;
        auto eq = line.find('=');
        if (eq == std::string::npos) continue;
        std::string key = line.substr(0, eq);
        std::string val = line.substr(eq + 1);

        if (key == "size") {
            info.size = static_cast<CorpusPos>(std::stol(val));
        } else if (key == "positional") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.positional_attrs.push_back(tok);
        } else if (key == "structural") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.structural_attrs.push_back(tok);
        } else if (key == "region_attrs") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.region_attrs.push_back(tok);
        } else if (key == "default_within") {
            info.default_within = val;
        } else if (key == "nested") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.nested_structs.push_back(tok);
        } else if (key == "overlapping") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.overlapping_structs.push_back(tok);
        } else if (key == "head_attrs") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.head_attrs.push_back(tok);
        } else if (key == "zerowidth") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.zerowidth_structs.push_back(tok);
        } else if (key == "multivalue") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.multivalue_attrs.push_back(tok);
        } else if (key == "kv_pipe") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.kv_pipe_attrs.push_back(tok);
        } else if (key == "numeric") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.numeric_attrs.push_back(tok);
        } else if (key.rfind("relation.", 0) == 0) {
            // a relation layer (relation_decl.h); one that does not parse is left out with a warning
            std::string err;
            if (auto r = parse_relation(key.substr(9), val, &err))
                info.relations.push_back(std::move(*r));
            else
                std::cerr << "Warning: " << path << ": " << err << "\n";
        } else if (key == "indexed_with") {
            info.indexed_with = val;
        } else if (key == "layout_version") {
            try { info.layout_version = std::stoi(val); } catch (...) { info.layout_version = -1; }
        } else if (key == "upgraded_with") {
            info.upgraded_with = val;
        } else if (key == "index_id") {
            info.index_id = val;
        } else if (key == "token_groups") {
            std::istringstream ss(val);
            std::string tok;
            while (std::getline(ss, tok, ','))
                if (!tok.empty()) info.token_group_structs.push_back(tok);
        }
    }
    return info;
}

namespace {

std::string hyphenize_token(const std::string& s) {
    std::string o;
    o.reserve(s.size());
    for (char c : s) {
        if (c == '_') o += '-';
        else o += c;
    }
    return o;
}

/// Public merged name: overlay-<layer>-<attr> with underscores in `attr` → hyphens.
std::string overlay_merged_attr(const std::string& layer_id, const std::string& name) {
    return "overlay-" + hyphenize_token(layer_id) + "-" + hyphenize_token(name);
}

std::string overlay_merged_struct(const std::string& layer_id, const std::string& st) {
    return "overlay-" + hyphenize_token(layer_id) + "-" + hyphenize_token(st);
}

std::string read_overlay_layer_id(const std::string& overlay_dir) {
    std::ifstream in(overlay_dir + "/overlay.info");
    if (in) {
        std::string line;
        while (std::getline(in, line)) {
            if (line.rfind("layer_id=", 0) == 0) {
                std::string v = line.substr(9);
                if (!v.empty()) return v;
            }
        }
    }
    namespace fs = std::filesystem;
    fs::path p(overlay_dir);
    if (p.has_filename()) {
        std::string fn = p.filename().string();
        if (!fn.empty()) return fn;
    }
    return "overlay";
}

bool overlay_attr_is_multivalue(const CorpusInfo& oi, const std::string& name) {
    for (const auto& m : oi.multivalue_attrs)
        if (m == name) return true;
    return false;
}

bool overlay_attr_is_numeric(const CorpusInfo& oi, const std::string& name) {
    for (const auto& m : oi.numeric_attrs)
        if (m == name) return true;
    return false;
}

bool overlay_attr_is_kv_pipe(const CorpusInfo& oi, const std::string& name) {
    for (const auto& m : oi.kv_pipe_attrs)
        if (m == name) return true;
    return false;
}

} // namespace

void Corpus::open(const std::string& dir_given, bool preload,
                  const std::vector<std::string>& overlay_dirs) {
    group_index_path_override_.clear();
    overlays_.clear();
    id_sets_ = std::make_shared<IdSetCache>();   // ids are per index: a fresh cache per open
    opened_as_ = dir_given;
    {
        // resolve symlinks once (ROOT/current -> versions/<id>): every file this
        // corpus opens later, lazily too, comes from the same version
        std::error_code ec;
        const std::filesystem::path canon = std::filesystem::canonical(dir_given, ec);
        dir_ = ec ? dir_given : canon.string();
    }
    const std::string& dir = dir_;
    info_ = read_info(dir_ + "/corpus.info");
    // an index this build cannot read: say so, instead of misreading it
    if (info_.layout_version > kIndexLayoutVersion)
        throw std::runtime_error(
            "The index in " + dir_ + " has layout version " + std::to_string(info_.layout_version) +
            (info_.indexed_with.empty() ? std::string() : " (built with pando " + info_.indexed_with + ")") +
            "; this pando (" + build_string() + ") reads layout versions " + std::to_string(kIndexLayoutOldest) +
            " to " + std::to_string(kIndexLayoutVersion) + ": use a newer pando");
    if (info_.layout_version < kIndexLayoutOldest)
        throw std::runtime_error(
            "The index in " + dir_ + " has layout version " +
            (info_.layout_version < 0 ? std::string("(unreadable)") : std::to_string(info_.layout_version)) +
            ", which this pando (" + build_string() + ") no longer reads: rebuild it with pando-index "
            "from its source (reindex needed)");

    std::unordered_set<std::string> pos_seen;
    for (const auto& name : info_.positional_attrs) pos_seen.insert(name);

    // Open a positional attribute from `src_dir` (file basename `src_name`)
    // and register it in attrs_ under `registered_name`. Shared between main
    // corpus loading and overlay loading (they differ only in source path and
    // public name). `is_mv` controls whether the MV sidecars are opened.
    // Stage 1 of PANDO-MULTIVALUE-FIELDS: forward MV index sidecar.
    // open_mv_fwd is a no-op when .mv.fwd.idx is absent (older corpora).
    auto open_positional_into = [&](const std::string& src_dir,
                                    const std::string& src_name,
                                    const std::string& registered_name,
                                    bool is_mv) {
        auto pa = std::make_unique<PositionalAttr>();
        pa->open(src_dir + "/" + src_name, info_.size, preload);
        if (is_mv) {
            pa->open_mv(src_dir + "/" + src_name, preload);
            pa->open_mv_fwd(src_dir + "/" + src_name, preload);
        }
        attrs_[registered_name] = std::move(pa);
    };

    for (const auto& name : info_.positional_attrs)
        open_positional_into(dir, name, name, is_multivalue(name));

    for (const auto& name : info_.structural_attrs) {
        auto sa = std::make_unique<StructuralAttr>();
        sa->open(dir + "/" + name + ".rgn", preload);
        std::string prefix = name + "_";
        for (const auto& ra : info_.region_attrs) {
            if (ra.size() > prefix.size() && ra.compare(0, prefix.size(), prefix) == 0) {
                std::string attr_name = ra.substr(prefix.size());
                std::string vpath = dir + "/" + ra + ".val";
                std::string ipath = dir + "/" + ra + ".val.idx";
                std::ifstream probe(vpath);
                if (probe.good())
                    sa->add_region_attr(attr_name, vpath, ipath, preload);
            }
        }
        structs_[name] = std::move(sa);
    }

    if (structs_.count("s")) {
        // dep.head, or (P4.3b, --compact-deps) only dep.head_rel8
        if (std::ifstream(dir + "/dep.head").good() || std::ifstream(dir + "/dep.head_rel8").good()) {
            deps_.open(dir, *structs_.at("s"), preload);
            has_deps_ = true;
        }
    }

    // Relation layers stored as deviations from the basic tree (relation_layer.h): need the tree and its label
    layers_.clear();
    // and pointer layers of their own (no inherit: discourse relations), which need no tree
    for (const auto& r : info_.relations) {
        if (r.kind != RelationDecl::Kind::Pointer || r.name == "head" || r.materialized) continue;
        const bool inherits = r.inherit == "head";
        if (inherits && !has_deps_) continue;
        if (!inherits && !r.inherit.empty()) continue;
        auto layer = std::make_unique<RelationLayer>();
        const PositionalAttr* label = attrs_.count("deprel") ? attrs_.at("deprel").get() : nullptr;
        if (layer->open(dir, r.name, inherits ? &deps_ : nullptr, inherits ? label : nullptr))
            layers_[r.name] = std::move(layer);
        else
            std::cerr << "Warning: relation." << r.name << " declared but its files in " << dir << " are missing or inconsistent\n";
    }

    // Translation units are equivalence layers without a declaration: a token attribute `tuid` and region
    // attributes `*_tuid` (`s_tuid`, `p_tuid`, `text_tuid`, TEITOK's alignment ids), so `[A] =:tuid [B]`,
    // `within s_tuid` and `--aligned s_tuid` work on any parallel index. Unmeasured (span -1, measured and recorded
    // by pando-index after a build); scope corpus, the widest, until measured (a default within never cuts them).
    add_implicit_tuid_layers();

    // P5.6 head attributes (after the dependency index: one without .dat reads its
    // source attribute at p + head_rel[p])
    head_attr_names_.clear();
    for (const auto& a : info_.head_attrs) {
        const std::string name = "head#" + a;
        if (attrs_.count(name) || !attrs_.count(a) || !std::ifstream(dir + "/" + name + ".rev.idx").good())
            continue;
        const bool has_dat = std::ifstream(dir + "/" + name + ".dat").good();
        if (!has_dat && !(has_deps_ && deps_.head_rel_data())) continue;
        open_positional_into(dir, name, name, false);
        if (!has_dat) {
            PositionalAttr& h = *attrs_.at(name);
            h.set_head_source(attrs_.at(a).get(), deps_.head_rel_data(), h.lexicon().lookup("<root>"));
        }
        head_attr_names_.push_back(name);
    }

    for (const std::string& odir : overlay_dirs) {
        CorpusInfo oi = read_info(odir + "/corpus.info");
        if (oi.size != info_.size) {
            throw std::runtime_error("Overlay " + odir + " size=" + std::to_string(oi.size) +
                                     " does not match main corpus size=" +
                                     std::to_string(info_.size));
        }
        const std::string layer = read_overlay_layer_id(odir);
        overlays_.emplace_back(layer, odir);
        for (const auto& name : oi.positional_attrs) {
            const std::string merged = overlay_merged_attr(layer, name);
            if (pos_seen.count(merged))
                throw std::runtime_error("Merged overlay attribute already exists: " + merged);
            pos_seen.insert(merged);
            const bool is_mv = overlay_attr_is_multivalue(oi, name);
            open_positional_into(odir, name, merged, is_mv);
            info_.positional_attrs.push_back(merged);
            if (is_mv &&
                std::find(info_.multivalue_attrs.begin(), info_.multivalue_attrs.end(), merged) ==
                    info_.multivalue_attrs.end())
                info_.multivalue_attrs.push_back(merged);
            const bool is_kvp = overlay_attr_is_kv_pipe(oi, name);
            if (is_kvp &&
                std::find(info_.kv_pipe_attrs.begin(), info_.kv_pipe_attrs.end(), merged) ==
                    info_.kv_pipe_attrs.end())
                info_.kv_pipe_attrs.push_back(merged);
            if (overlay_attr_is_numeric(oi, name) &&
                std::find(info_.numeric_attrs.begin(), info_.numeric_attrs.end(), merged) ==
                    info_.numeric_attrs.end())
                info_.numeric_attrs.push_back(merged);
        }
        for (const auto& st : oi.token_group_structs) {
            const std::string ms = overlay_merged_struct(layer, st);
            if (std::find(info_.token_group_structs.begin(), info_.token_group_structs.end(), ms) ==
                info_.token_group_structs.end())
                info_.token_group_structs.push_back(ms);
            group_index_path_override_[ms] = odir + "/groups/" + st + ".jsonl";
        }
    }
}

std::vector<std::string> discover_overlays(const std::string& index_dir,
                                           std::vector<std::string>* skipped) {
    namespace fs = std::filesystem;
    std::vector<std::string> out;
    std::error_code ec;
    const fs::path root = fs::path(index_dir) / "overlays";
    if (!fs::is_directory(root, ec)) return out;
    const fs::path main_info = fs::path(index_dir) / "corpus.info";
    const auto main_time = fs::last_write_time(main_info, ec);
    if (ec) return out;
    CorpusPos main_size = 0;
    try { main_size = read_info(main_info.string()).size; } catch (...) { return out; }
    for (const auto& e : fs::directory_iterator(root, ec)) {
        const fs::path d = e.path();
        const std::string name = d.filename().string();
        if (name.empty() || name[0] == '.' || !fs::is_regular_file(d / "overlay.info", ec)
            || !fs::is_regular_file(d / "corpus.info", ec))
            continue;   // not an overlay (or one still being written: it appears by rename when done)
        std::string why;
        try {
            if (read_info((d / "corpus.info").string()).size != main_size) why = "size differs from the main index";
            else if (fs::last_write_time(d / "corpus.info", ec) < main_time) why = "older than the main index";
        } catch (const std::exception& x) {
            why = x.what();
        }
        if (why.empty()) out.push_back(d.string());
        else if (skipped) skipped->push_back(d.string() + ": " + why);
    }
    std::sort(out.begin(), out.end());
    return out;
}

const PositionalAttr& Corpus::attr(const std::string& name) const {
    auto it = attrs_.find(name);
    if (it == attrs_.end())
        throw std::runtime_error("Unknown attribute: " + name);
    return *it->second;
}

bool Corpus::has_attr(const std::string& name) const {
    return attrs_.count(name) > 0;
}

const StructuralAttr& Corpus::structure(const std::string& name) const {
    auto it = structs_.find(name);
    if (it == structs_.end())
        throw std::runtime_error("Unknown structure: " + name);
    return *it->second;
}

bool Corpus::has_structure(const std::string& name) const {
    return structs_.count(name) > 0;
}

bool Corpus::is_nested(const std::string& name) const {
    for (const auto& s : info_.nested_structs)
        if (s == name) return true;
    return false;
}

bool Corpus::is_overlapping(const std::string& name) const {
    for (const auto& s : info_.overlapping_structs)
        if (s == name) return true;
    return false;
}

bool Corpus::is_zerowidth(const std::string& name) const {
    for (const auto& s : info_.zerowidth_structs)
        if (s == name) return true;
    return false;
}

// ── Phase A: GroupIndex loader (parses groups/<struct>.jsonl) ───────────
//
// The format is line-delimited JSON written by StreamingBuilder::
// write_token_group_indexes(). Strings are escaped only for `"` and `\`,
// so a tiny hand-rolled parser is enough — bringing in a JSON dependency
// just for this would be overkill.

namespace {

// Read a JSON-escaped string starting at the opening '"' index. Sets *next
// to one past the closing '"'. Throws on unterminated input.
std::string parse_json_string(const std::string& s, size_t pos, size_t* next) {
    if (pos >= s.size() || s[pos] != '"')
        throw std::runtime_error("groups jsonl: expected '\"'");
    ++pos;
    std::string out;
    while (pos < s.size() && s[pos] != '"') {
        if (s[pos] == '\\' && pos + 1 < s.size()) {
            out += s[pos + 1];
            pos += 2;
        } else {
            out += s[pos++];
        }
    }
    if (pos >= s.size())
        throw std::runtime_error("groups jsonl: unterminated string");
    *next = pos + 1;
    return out;
}

long long parse_json_int(const std::string& s, size_t pos, size_t* next) {
    while (pos < s.size() && (s[pos] == ' ' || s[pos] == '\t')) ++pos;
    size_t start = pos;
    if (pos < s.size() && (s[pos] == '-' || s[pos] == '+')) ++pos;
    while (pos < s.size() && s[pos] >= '0' && s[pos] <= '9') ++pos;
    if (pos == start)
        throw std::runtime_error("groups jsonl: expected number");
    *next = pos;
    return std::stoll(s.substr(start, pos - start));
}

// Find the position of `"key":` in a JSONL line. Returns std::string::npos
// if missing. Cheap-and-cheerful (no nested-string awareness needed for
// our flat schema).
size_t find_key(const std::string& s, const std::string& key) {
    std::string needle = "\"" + key + "\":";
    return s.find(needle);
}

} // namespace

void GroupIndex::load(const std::string& path) {
    std::ifstream in(path);
    if (!in) { loaded_ = true; return; }
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) continue;
        GroupRecord rec;

        size_t kpos = find_key(line, "gid");
        if (kpos == std::string::npos)
            throw std::runtime_error(path + ": record missing 'gid'");
        size_t next;
        rec.gid = parse_json_string(line, kpos + 6, &next);

        kpos = find_key(line, "first");
        if (kpos != std::string::npos)
            rec.first = static_cast<CorpusPos>(
                parse_json_int(line, kpos + 8, &next));

        kpos = find_key(line, "last");
        if (kpos != std::string::npos)
            rec.last = static_cast<CorpusPos>(
                parse_json_int(line, kpos + 7, &next));

        kpos = find_key(line, "spans");
        if (kpos != std::string::npos) {
            size_t p = kpos + 8;  // past "spans":
            if (p < line.size() && line[p] == '[') {
                ++p;
                while (p < line.size() && line[p] != ']') {
                    while (p < line.size() && (line[p] == ' ' || line[p] == ',')) ++p;
                    if (p >= line.size() || line[p] != '[') break;
                    ++p;
                    long long a = parse_json_int(line, p, &p);
                    while (p < line.size() && (line[p] == ' ' || line[p] == ',')) ++p;
                    long long b = parse_json_int(line, p, &p);
                    while (p < line.size() && line[p] != ']') ++p;
                    if (p < line.size()) ++p;  // past ']'
                    rec.spans.emplace_back(static_cast<CorpusPos>(a),
                                           static_cast<CorpusPos>(b));
                }
            }
        }

        kpos = find_key(line, "props");
        if (kpos != std::string::npos) {
            size_t p = kpos + 8;  // past "props":
            if (p < line.size() && line[p] == '{') {
                ++p;
                while (p < line.size() && line[p] != '}') {
                    while (p < line.size() && (line[p] == ' ' || line[p] == ',')) ++p;
                    if (p >= line.size() || line[p] != '"') break;
                    std::string k = parse_json_string(line, p, &p);
                    while (p < line.size() && (line[p] == ' ' || line[p] == ':')) ++p;
                    std::string v = parse_json_string(line, p, &p);
                    rec.props.emplace_back(std::move(k), std::move(v));
                }
            }
        }

        records_.push_back(std::move(rec));
    }
    loaded_ = true;
}

struct Corpus::IdSetCache {
    std::mutex mu;
    std::list<std::string> lru;   // front = most recent
    struct Entry {
        std::shared_ptr<const IdSet> ids;
        std::list<std::string>::iterator pos;
    };
    std::unordered_map<std::string, Entry> map;
    size_t total = 0;
    size_t budget = [] {
        const char* e = std::getenv("PANDO_IDSET_CACHE_IDS");
        return e && *e ? static_cast<size_t>(std::strtoull(e, nullptr, 10)) : size_t(8) << 20;
    }();
};

std::shared_ptr<const Corpus::IdSet> Corpus::cached_id_set(const std::string& key) const {
    if (!id_sets_) return nullptr;
    std::lock_guard<std::mutex> lock(id_sets_->mu);
    auto it = id_sets_->map.find(key);
    if (it == id_sets_->map.end()) return nullptr;
    id_sets_->lru.splice(id_sets_->lru.begin(), id_sets_->lru, it->second.pos);
    return it->second.ids;
}

void Corpus::cache_id_set(const std::string& key, std::shared_ptr<const IdSet> ids) const {
    if (!id_sets_ || !ids) return;
    IdSetCache& c = *id_sets_;
    if (c.budget == 0 || ids->size() > c.budget / 4) return;   // too large to be worth keeping
    std::lock_guard<std::mutex> lock(c.mu);
    if (c.map.count(key)) return;
    c.lru.push_front(key);
    c.total += ids->size();
    c.map.emplace(key, IdSetCache::Entry{std::move(ids), c.lru.begin()});
    while (c.total > c.budget && !c.lru.empty()) {
        auto victim = c.map.find(c.lru.back());
        c.total -= victim->second.ids->size();
        c.map.erase(victim);
        c.lru.pop_back();
    }
}

const GroupIndex& Corpus::group_index(const std::string& name) const {
    std::lock_guard<std::mutex> lock(*group_mu_);
    auto it = group_indexes_.find(name);
    if (it != group_indexes_.end()) return *it->second;
    auto gi = std::make_unique<GroupIndex>();
    std::string path = dir_ + "/groups/" + name + ".jsonl";
    auto pit = group_index_path_override_.find(name);
    if (pit != group_index_path_override_.end()) path = pit->second;
    gi->load(path);
    auto& ref = *gi;
    group_indexes_[name] = std::move(gi);
    return ref;
}

bool Corpus::is_multivalue(const std::string& name) const {
    // Support both bare "wsd" and named-token-qualified "a.wsd" forms.
    // Strip the prefix up to the first '.' if present.
    std::string_view bare = name;
    auto dot = bare.find('.');
    if (dot != std::string_view::npos)
        bare = bare.substr(dot + 1);
    for (const auto& s : info_.multivalue_attrs)
        if (bare == s) return true;
    return false;
}

bool Corpus::is_numeric(const std::string& name) const {
    std::string_view bare = name;
    if (bare.rfind("match.", 0) == 0) bare = bare.substr(6);
    for (const auto& s : info_.numeric_attrs)
        if (bare == s) return true;
    return false;
}

bool Corpus::is_kv_pipe(const std::string& name) const {
    std::string_view bare = name;
    auto dot = bare.find('.');
    if (dot != std::string_view::npos)
        bare = bare.substr(dot + 1);
    for (const auto& s : info_.kv_pipe_attrs)
        if (bare == s) return true;
    return false;
}

std::string Corpus::index_identity() const {
    if (!info_.index_id.empty()) return info_.index_id;
    struct stat st;
    if (::stat((dir_ + "/corpus.info").c_str(), &st) != 0) return "";
    return "info:" + std::to_string(static_cast<long long>(st.st_mtime)) + ":"
        + std::to_string(static_cast<long long>(st.st_size));
}

std::string Corpus::display_name() const {
    namespace fs = std::filesystem;
    fs::path p(opened_as_.empty() ? dir_ : opened_as_);
    while (!p.empty() && p.filename().empty()) p = p.parent_path();   // trailing '/'
    if (p.filename() == "current") p = p.parent_path();
    else if (p.parent_path().filename() == "versions") p = p.parent_path().parent_path();
    std::string name = p.filename().string();
    if (name.size() > 4 && name.compare(name.size() - 4, 4, "_idx") == 0) name.resize(name.size() - 4);
    return name;
}

void Corpus::add_implicit_tuid_layers() {
    auto is_tuid = [](const std::string& n) {
        return n == "tuid" || (n.size() > 5 && n.compare(n.size() - 5, 5, "_tuid") == 0);
    };
    std::vector<std::string> names;
    for (const auto& n : info_.positional_attrs)
        if (n == "tuid") names.push_back(n);
    for (const auto& n : info_.region_attrs)
        if (is_tuid(n)) names.push_back(n);
    for (const auto& n : names) {
        if (relation(n)) continue;   // declared (and measured) in corpus.info
        // readable as classes (equivalence_classes.h), checked without building anything (a large index opens
        // fast): a token attribute (multivalue: with its forward index), or a region attribute with its reverse index
        // (multivalue or not: its values are split into ids)
        if (has_attr(n)) {
            if (is_multivalue(n) && !(attr(n).has_mv() && attr(n).has_mv_fwd())) continue;
        } else {
            RegionAttrParts parts;
            if (!split_region_attr_name(n, parts) || !has_structure(parts.struct_name)) continue;
            const StructuralAttr& sa = structure(parts.struct_name);
            const auto key = resolve_region_attr_key(sa, parts.struct_name, parts.attr_name);
            if (!key || !sa.has_region_value_reverse(*key)) continue;
        }
        RelationDecl d;
        d.name = n;
        d.kind = RelationDecl::Kind::Equivalence;
        d.attr = n;
        d.scope = "corpus";
        d.endpoints = "token";
        info_.relations.push_back(std::move(d));
    }
}

}  // namespace pando
