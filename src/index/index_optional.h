#pragma once

// The optional parts of an index: files derived from the indexed data that only make queries faster or
// serve one command, and that a corpus on a small disk can do without. Which parts exist is chosen when
// the index is built (`pando-index --lean`, `--bitmaps none`, …) or later (`--upgrade`). A part that is
// switched off is remembered in corpus.info as an empty `<key>=` line, so a later `--upgrade` with the
// default ("auto") leaves it off; an explicit list switches it on again.

#include <cstdint>
#include <string>

namespace pando {

enum class OptionalPart {
    Bitmaps,      // <attr>.bm, <struct>.bnd.bm (+ .idx)    corpus.info: bitmaps=
    DepPairs,     // dep.pair.<H>.<C>.rev (+ .idx)          corpus.info: dep_pairs=
    DcollTotals,  // <attr>.dcoll                           corpus.info: dcoll_attrs=
    HeadAttrs,    // head#<attr>.* (heads' attributes)      corpus.info: head_attrs=
};

const char* optional_part_key(OptionalPart p);
const char* optional_part_label(OptionalPart p);

bool optional_part_off(const std::string& dir, OptionalPart p);        // switched off (recorded)
void optional_part_record_off(const std::string& dir, OptionalPart p);
void optional_part_record_on(const std::string& dir, OptionalPart p);

struct RemovedFiles {
    size_t files = 0;
    uint64_t bytes = 0;
};
/// Delete the part's files from `dir`. Throws std::runtime_error when a file cannot be removed.
RemovedFiles optional_part_remove(const std::string& dir, OptionalPart p);

/// What `pando-index` does with one part, given the option it was given. `value`: "none", "auto" (the part's
/// default) or an explicit list; `is_default`: value is the default. Returns true when the part is to be built
/// (default or explicit, not switched off), false when it stays off (files removed and recorded for "none";
/// recorded earlier for a default). `removed` is filled when files were removed.
bool optional_part_apply(const std::string& dir, OptionalPart p, const std::string& value, bool is_default,
                         RemovedFiles* removed);

}  // namespace pando
