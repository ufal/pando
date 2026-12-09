#include "index/index_optional.h"

#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <vector>

namespace pando {

namespace fs = std::filesystem;

const char* optional_part_key(OptionalPart p) {
    switch (p) {
        case OptionalPart::Bitmaps: return "bitmaps";
        case OptionalPart::DepPairs: return "dep_pairs";
        case OptionalPart::DcollTotals: return "dcoll_attrs";
        case OptionalPart::HeadAttrs: return "head_attrs";
    }
    return "";
}

const char* optional_part_label(OptionalPart p) {
    switch (p) {
        case OptionalPart::Bitmaps: return "bitmaps";
        case OptionalPart::DepPairs: return "edge postings";
        case OptionalPart::DcollTotals: return "dcoll totals";
        case OptionalPart::HeadAttrs: return "head attributes";
    }
    return "";
}

static bool ends_with(const std::string& s, const std::string& suf) {
    return s.size() >= suf.size() && s.compare(s.size() - suf.size(), suf.size(), suf) == 0;
}

static bool belongs_to(const std::string& name, OptionalPart p) {
    switch (p) {
        case OptionalPart::Bitmaps: return ends_with(name, ".bm") || ends_with(name, ".bm.idx");
        case OptionalPart::DepPairs: return name.rfind("dep.pair.", 0) == 0;
        case OptionalPart::DcollTotals: return ends_with(name, ".dcoll");
        case OptionalPart::HeadAttrs: return name.rfind("head#", 0) == 0;
    }
    return false;
}

static std::vector<std::string> read_lines(const std::string& path) {
    std::vector<std::string> lines;
    std::ifstream in(path);
    for (std::string line; std::getline(in, line);) lines.push_back(line);
    return lines;
}

static bool write_lines(const std::string& path, const std::vector<std::string>& lines) {
    const std::string tmp = path + ".tmp";
    {
        std::ofstream out(tmp);
        if (!out) return false;
        for (const auto& l : lines) out << l << "\n";
        if (!out) return false;
    }
    std::error_code ec;
    fs::rename(tmp, path, ec);
    return !ec;
}

bool optional_part_off(const std::string& dir, OptionalPart p) {
    const std::string line = std::string(optional_part_key(p)) + "=";
    for (const auto& l : read_lines(dir + "/corpus.info"))
        if (l == line) return true;
    return false;
}

void optional_part_record_off(const std::string& dir, OptionalPart p) {
    if (optional_part_off(dir, p)) return;
    std::ofstream out(dir + "/corpus.info", std::ios::app);
    out << optional_part_key(p) << "=\n";
}

void optional_part_record_on(const std::string& dir, OptionalPart p) {
    const std::string line = std::string(optional_part_key(p)) + "=";
    auto lines = read_lines(dir + "/corpus.info");
    std::vector<std::string> kept;
    for (auto& l : lines)
        if (l != line) kept.push_back(std::move(l));
    if (kept.size() != lines.size()) write_lines(dir + "/corpus.info", kept);
}

RemovedFiles optional_part_remove(const std::string& dir, OptionalPart p) {
    RemovedFiles r;
    std::error_code ec;
    std::vector<fs::path> doomed;
    for (const auto& e : fs::directory_iterator(dir, ec)) {
        if (!e.is_regular_file(ec)) continue;
        if (belongs_to(e.path().filename().string(), p)) doomed.push_back(e.path());
    }
    for (const auto& path : doomed) {
        const uint64_t sz = fs::file_size(path, ec);
        if (!fs::remove(path, ec) || ec)
            throw std::runtime_error("cannot remove " + path.string() + ": " + ec.message());
        ++r.files;
        r.bytes += sz;
    }
    return r;
}

bool optional_part_apply(const std::string& dir, OptionalPart p, const std::string& value, bool is_default,
                         RemovedFiles* removed) {
    if (value == "none") {
        const RemovedFiles r = optional_part_remove(dir, p);
        if (removed) *removed = r;
        optional_part_record_off(dir, p);
        return false;
    }
    if (is_default && optional_part_off(dir, p)) return false;   // stays off
    optional_part_record_on(dir, p);                              // explicit (or never off): on
    return true;
}

}  // namespace pando
