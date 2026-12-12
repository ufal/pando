cmake_minimum_required(VERSION 3.16)
# Minimum macOS for the binaries (must come before project(); without it the
# toolchain targets the build host's own macOS version, which older Macs can't run).
# Override with -DCMAKE_OSX_DEPLOYMENT_TARGET=…
set(CMAKE_OSX_DEPLOYMENT_TARGET "14.0" CACHE STRING "Minimum macOS version")
project(pando VERSION 0.4.11 LANGUAGES C CXX)

include(CTest)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
# C++20 features that newer clang accepts in C++17 mode with only a warning (e.g. lambdas capturing structured
# bindings) are hard errors on older compilers (Apple clang 15): make them errors here too
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    add_compile_options($<$<COMPILE_LANGUAGE:CXX>:-Werror=c++20-extensions>)
endif()

# Optional: HTTP server (cpp-httplib, header-only)
include(FetchContent)
if(POLICY CMP0169)
    # FetchContent_Populate() is deprecated on newer CMake; CMP0169=OLD keeps this project quiet.
    cmake_policy(SET CMP0169 OLD)
endif()
FetchContent_Declare(httplib
    GIT_REPOSITORY https://github.com/yhirose/cpp-httplib.git
    GIT_TAG v0.14.3
)
FetchContent_MakeAvailable(httplib)

# Regex engines for attribute values (core/regex_engine.h), both UTF-8 aware (`.` = one character):
#   RE2 (libre2-dev / brew re2): linear time, 3-4x faster lexicon scans, `(?i)`; tried first.
#   PCRE2 (libpcre2-dev / brew pcre2): always required; takes what RE2 cannot compile
#   (backreferences, lookaround) and everything when RE2 is off.
# PANDO_USE_RE2:  ON (default): RE2 required;  AUTO: RE2 when found, else PCRE2 only (a warning);
#   OFF: PCRE2 only, deliberately (a quick local build).
set(PANDO_USE_RE2 "ON" CACHE STRING "Regex engine: ON | AUTO | OFF")
set_property(CACHE PANDO_USE_RE2 PROPERTY STRINGS ON AUTO OFF)

# CWB/CQP dialect: optional static library (GPL-2+ if derived from IMS CWB sources). Can be
# disabled for minimal builds or shipped separately; see dev/CQL-DIALECT-LICENSING.md.
option(PANDO_CWB_DIALECT "Build CWB/CQP lexer, parser, and translate_cwb_program" ON)

# PML-TQ dialect: lexer/parser scaffold + translate_pmltq_program (see dev/PMLTQ-ROADMAP.md).
option(PANDO_PMLTQ_DIALECT "Build PML-TQ lexer, parser stub, and translate_pmltq_program" ON)

# Manatee CQL dialect (Sketch Engine / KonText): written from manatee-open's grammar (query/cqpeval.y) as a
# specification, see dev/CQL-MANATEE-DIALECT.md.
option(PANDO_MANATEE_DIALECT "Build the Manatee CQL lexer, parser and translate_manatee_program" ON)

set(PANDO_WITH_RE2 OFF)
string(TOUPPER "${PANDO_USE_RE2}" _pando_re2_mode)
if(NOT _pando_re2_mode STREQUAL "OFF" AND NOT _pando_re2_mode STREQUAL "FALSE" AND NOT _pando_re2_mode STREQUAL "0")
    find_package(re2 QUIET)
    if(re2_FOUND)
        set(PANDO_WITH_RE2 ON)
    else()
        # pkg-config (Linux with libre2-dev)
        find_package(PkgConfig QUIET)
        if(PKG_CONFIG_FOUND)
            pkg_check_modules(RE2 QUIET re2)
            if(RE2_FOUND)
                set(PANDO_WITH_RE2 ON)
            endif()
        endif()
    endif()
    if(NOT PANDO_WITH_RE2 AND NOT _pando_re2_mode STREQUAL "AUTO")
        message(FATAL_ERROR "RE2 not found. Install it (brew install re2 on macOS, apt install libre2-dev "
                "on Debian/Ubuntu, dnf install re2-devel on Fedora/RHEL) and configure again. Without RE2, "
                "regex queries run on PCRE2 alone; to accept that, configure with -DPANDO_USE_RE2=OFF (or AUTO).")
    endif()
    if(NOT PANDO_WITH_RE2)
        message(WARNING "RE2 not found: regexes run on PCRE2 alone. Install libre2-dev / re2 for a production build.")
    endif()
endif()
message(STATUS "pando regex engine: ${PANDO_WITH_RE2} (RE2; OFF = PCRE2 only)  [PANDO_USE_RE2=${PANDO_USE_RE2}]")

find_package(PkgConfig REQUIRED)
pkg_check_modules(PCRE2 REQUIRED libpcre2-8)
message(STATUS "pando PCRE2: ${PCRE2_VERSION}")

if(PANDO_CWB_DIALECT)
    add_library(pando_cwb_dialect STATIC
        src/query/dialect/cwb/cwb_translate.cpp
        src/query/dialect/cwb/cwb_lexer.cpp
        src/query/dialect/cwb/cwb_parser.cpp
    )
else()
    add_library(pando_cwb_dialect STATIC
        src/query/dialect/cwb/cwb_translate_stub.cpp
    )
endif()
target_include_directories(pando_cwb_dialect PUBLIC src)

# Default path to interim PEG bridge script (dev/pmltq-gold/parse_ast_sql.js); override with PMLTQ_GOLD_SCRIPT at runtime.
# Use CURRENT_SOURCE_DIR so this tree still resolves when Pando is add_subdirectory()'d (e.g. flexicorp_pando).
set(PMLTQ_GOLD_SCRIPT_PATH "${CMAKE_CURRENT_SOURCE_DIR}/dev/pmltq-gold/parse_ast_sql.js")
configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/pmltq_gold_paths.cpp.in"
    "${CMAKE_BINARY_DIR}/pmltq_gold_paths.cpp"
    @ONLY)

if(PANDO_PMLTQ_DIALECT)
    add_library(pando_pmltq_dialect STATIC
        "${CMAKE_BINARY_DIR}/pmltq_gold_paths.cpp"
        src/query/dialect/pmltq/pmltq_lexer.cpp
        src/query/dialect/pmltq/pmltq_parser.cpp
        src/query/dialect/pmltq/pmltq_test_lower.cpp
        src/query/dialect/pmltq/pmltq_native_lower.cpp
        src/query/dialect/pmltq/pmltq_cond_lower.cpp
        src/query/dialect/pmltq/pmltq_gold_json.cpp
        src/query/dialect/pmltq/pmltq_gold_bridge.cpp
        src/query/dialect/pmltq/pmltq_gold_lower.cpp
        src/query/dialect/pmltq/pmltq_translate.cpp
    )
else()
    add_library(pando_pmltq_dialect STATIC
        src/query/dialect/pmltq/pmltq_translate_stub.cpp
    )
endif()
target_include_directories(pando_pmltq_dialect PUBLIC src)

if(PANDO_MANATEE_DIALECT)
    add_library(pando_manatee_dialect STATIC
        src/query/dialect/manatee/manatee_lexer.cpp
        src/query/dialect/manatee/manatee_parser.cpp
        src/query/dialect/manatee/manatee_lower.cpp
        src/query/dialect/manatee/manatee_translate.cpp
    )
else()
    add_library(pando_manatee_dialect STATIC
        src/query/dialect/manatee/manatee_translate_stub.cpp
    )
endif()
target_include_directories(pando_manatee_dialect PUBLIC src)

# Build identity (git describe) for --version, /health, /info: regenerated on
# every build, rewritten only when it changes.
set(PANDO_BUILD_INFO_CPP "${CMAKE_CURRENT_BINARY_DIR}/pando_build_info.cpp")
set(PANDO_BUILD_INFO_ARGS -DSRC=${CMAKE_CURRENT_SOURCE_DIR} -DOUT=${PANDO_BUILD_INFO_CPP}
    -DVERSION=${PROJECT_VERSION} -P ${CMAKE_CURRENT_SOURCE_DIR}/cmake/build_info.cmake)
execute_process(COMMAND ${CMAKE_COMMAND} ${PANDO_BUILD_INFO_ARGS})
add_custom_target(pando_build_info
    COMMAND ${CMAKE_COMMAND} ${PANDO_BUILD_INFO_ARGS}
    BYPRODUCTS ${PANDO_BUILD_INFO_CPP}
    COMMENT "pando build identity")

# Shared library: libpando.so / libpando.dylib (#43)
# Packages pando_core + pando_api + C FFI wrappers (pando_ffi.h, server_capi.h) for
# external consumers. Enable with: cmake -DPANDO_BUILD_SHARED=ON ..
# The static libraries it bundles must then be position independent (thread-local
# storage in them cannot be linked into a shared object otherwise); embedders that
# add this tree with add_subdirectory (flexicorp_pando) set the same themselves.
option(PANDO_BUILD_SHARED "Build libpando shared library" OFF)
if(PANDO_BUILD_SHARED)
    set(CMAKE_POSITION_INDEPENDENT_CODE ON)
endif()

add_library(pando_core STATIC
    ${PANDO_BUILD_INFO_CPP}
    src/core/build_info.cpp
    src/core/mmap_file.cpp
    src/core/regex_engine.cpp
    src/core/worker_pool.cpp
    src/core/count_hierarchy_json.cpp
    src/core/geo.cpp
    src/core/dates.cpp
    src/index/lexicon.cpp
    src/index/fold_map.cpp
    src/index/fold_index.cpp
    src/index/dep_pair_index.cpp
    src/index/bitmap_index.cpp
    src/index/packed_postings.cpp
    src/index/packed_dat.cpp
    src/index/index_publish.cpp
    src/index/index_upgrade.cpp
    src/index/index_optional.cpp
    src/index/head_attr.cpp
    src/index/dcoll_totals_file.cpp
    src/index/positional_attr.cpp
    src/index/structural_attr.cpp
    src/index/dependency_index.cpp
    src/index/relation_decl.cpp
    src/index/relation_layer.cpp
    src/corpus/derive_deps.cpp
    src/corpus/equivalence_layer.cpp
    src/corpus/corpus.cpp
    src/corpus/builder.cpp
    src/corpus/vertical_tag.cpp
    src/corpus/vertical_regions.cpp
    src/corpus/streaming_builder.cpp
    src/query/lexer.cpp
    src/query/parser.cpp
    src/query/dialect/tiger/tiger_translate.cpp
    src/query/dialect/dialect.cpp
    src/query/executor.cpp
    src/query/executor_layers.cpp
    src/query/executor_classes.cpp
    src/query/executor_manatee.cpp
    src/query/executor_aligned.cpp
    src/query/executor_aggregate.cpp
    src/query/executor_sort.cpp
    src/query/sort_field.cpp
    src/query/executor_tabulate.cpp
    src/query/date_notes.cpp
    src/query/geo_fields.cpp
    src/subcorpus/position_set.cpp
    src/subcorpus/subcorpus.cpp
    src/subcorpus/restrict.cpp
    src/api/index_api.cpp
)
target_include_directories(pando_core PUBLIC src)
add_dependencies(pando_core pando_build_info)
target_link_libraries(pando_core PUBLIC pando_cwb_dialect pando_pmltq_dialect pando_manatee_dialect)
# The CWB dialect calls back into the core (cwb_parser.cpp uses Parser::parse_global_filter_text), so the
# two static libraries depend on each other. Saying so lets CMake repeat them on the link line: GNU ld
# reads a static library once, in order, and otherwise leaves the call unresolved in a program that does
# not already pull in parser.o (cwb_dialect_test); macOS's linker does not care about the order.
target_link_libraries(pando_cwb_dialect PUBLIC pando_core)

if(PANDO_WITH_RE2)
    target_compile_definitions(pando_core PUBLIC PANDO_USE_RE2)
    if(re2_FOUND)
        # Modern CMake target from find_package(re2)
        target_link_libraries(pando_core PUBLIC re2::re2)
    else()
        # pkg-config fallback
        target_include_directories(pando_core PUBLIC ${RE2_INCLUDE_DIRS})
        target_link_libraries(pando_core PUBLIC ${RE2_LIBRARIES})
    endif()
endif()

target_include_directories(pando_core PUBLIC ${PCRE2_INCLUDE_DIRS})
target_link_directories(pando_core PUBLIC ${PCRE2_LIBRARY_DIRS})
target_link_libraries(pando_core PUBLIC ${PCRE2_LIBRARIES})

add_executable(pando-index src/cli/index_main.cpp)
target_link_libraries(pando-index PRIVATE pando_core)

add_executable(pando-check src/cli/check_main.cpp)
target_link_libraries(pando-check PRIVATE pando_core)

add_executable(cwb-import src/cli/cwb_import_main.cpp)
target_link_libraries(cwb-import PRIVATE pando_core)

# API layer: query execution + JSON (used by CLI and server)
add_library(pando_api STATIC src/api/query_json.cpp src/api/kwic_view.cpp src/api/aligned_pieces.cpp src/api/program_api.cpp src/api/query_jobs.cpp src/api/group_counts.cpp src/api/coll_counts.cpp src/api/dcoll_totals.cpp src/api/result_cache.cpp src/api/corpus_warm.cpp
    src/api/server_api.cpp src/api/server_capi.cpp src/api/sessions.cpp
    src/api/limits.cpp src/api/hit_steps.cpp
    src/api/subcorpus_request.cpp src/api/subcorpus_stats.cpp src/api/program_subcorpora.cpp)
target_include_directories(pando_api PUBLIC src)
find_package(Threads REQUIRED)
target_link_libraries(pando_api PUBLIC pando_core Threads::Threads)


configure_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/pando_version.h.in"
    "${CMAKE_CURRENT_BINARY_DIR}/pando_version.h"
    @ONLY)

# Interactive REPL: linenoise (BSD) for line editing, history, up/down arrows.
# FetchContent (first configure needs network). Disabled on Windows (fallback: std::getline).
# Upstream has no CMakeLists.txt; PATCH_COMMAND copies ours so only MakeAvailable is needed (CMP0169).
option(PANDO_LINENOISE_REPL "Link linenoise for interactive pando REPL" ON)
if(PANDO_LINENOISE_REPL AND NOT WIN32)
    FetchContent_Declare(linenoise_fc
        GIT_REPOSITORY https://github.com/antirez/linenoise.git
        GIT_TAG 452e3793858a15cc006bb3aa3ea06378eb98c5b5
    )
    # Upstream linenoise ships no CMakeLists.txt; instead of patching the fetched tree
    # (which can be brittle in containerized environments), we populate and wire it up
    # via an explicit target.
    FetchContent_GetProperties(linenoise_fc)
    if(NOT linenoise_fc_POPULATED)
        FetchContent_Populate(linenoise_fc)
    endif()
    add_library(pando_linenoise STATIC "${linenoise_fc_SOURCE_DIR}/linenoise.c")
    target_include_directories(pando_linenoise PUBLIC "${linenoise_fc_SOURCE_DIR}")
    set_target_properties(pando_linenoise PROPERTIES C_STANDARD 99)
endif()

# CLI executable
add_executable(pando src/cli/query_main.cpp)
target_include_directories(pando PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(pando PRIVATE pando_api)
if(TARGET pando_linenoise)
    target_link_libraries(pando PRIVATE pando_linenoise)
    target_compile_definitions(pando PRIVATE PANDO_HAVE_LINENOISE=1)
endif()
if(PANDO_CWB_DIALECT)
    target_compile_definitions(pando PRIVATE PANDO_WITH_CWB_DIALECT=1)
endif()

if(BUILD_TESTING AND PANDO_CWB_DIALECT)
    add_executable(cwb_dialect_test src/query/dialect/cwb/cwb_dialect_test.cpp)
    target_link_libraries(cwb_dialect_test PRIVATE pando_core)
    add_test(NAME cwb_dialect COMMAND cwb_dialect_test)
endif()

if(BUILD_TESTING AND PANDO_MANATEE_DIALECT)
    add_executable(manatee_dialect_test src/query/dialect/manatee/manatee_dialect_test.cpp)
    target_link_libraries(manatee_dialect_test PRIVATE pando_manatee_dialect)
    add_test(NAME manatee_dialect COMMAND manatee_dialect_test)
endif()

if(BUILD_TESTING AND PANDO_PMLTQ_DIALECT)
    add_executable(pmltq_dialect_test src/query/dialect/pmltq/pmltq_dialect_test.cpp)
    target_link_libraries(pmltq_dialect_test PRIVATE pando_pmltq_dialect)
    add_test(NAME pmltq_dialect COMMAND pmltq_dialect_test WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
endif()

if(BUILD_TESTING)
    add_executable(tiger_dialect_test src/query/dialect/tiger/tiger_dialect_test.cpp)
    target_link_libraries(tiger_dialect_test PRIVATE pando_core)
    add_test(NAME tiger_dialect COMMAND tiger_dialect_test)
    add_executable(dialect_test src/query/dialect/dialect_test.cpp)
    target_link_libraries(dialect_test PRIVATE pando_core)
    add_test(NAME dialect COMMAND dialect_test)
    add_executable(parser_quoted_test src/query/parser_quoted_test.cpp)
    target_link_libraries(parser_quoted_test PRIVATE pando_core)
    add_test(NAME parser_quoted COMMAND parser_quoted_test)
    add_executable(worker_pool_test src/core/worker_pool_test.cpp)
    target_link_libraries(worker_pool_test PRIVATE pando_core)
    add_test(NAME worker_pool COMMAND worker_pool_test)
    # dates: EDTF levels 0 and 1, the old reading, the date functions (core/dates)
    add_executable(dates_test src/core/dates_test.cpp)
    target_link_libraries(dates_test PRIVATE pando_core)
    add_test(NAME dates COMMAND dates_test)
    # keyness lists keep both sides (focus and reference keywords)
    add_executable(keyness_select_test src/query/keyness_select_test.cpp)
    target_include_directories(keyness_select_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME keyness_select COMMAND keyness_select_test)
    # token attributes named like region attributes: refused (prefix) or always an error (clash)
    add_executable(attr_names_test src/corpus/attr_names_test.cpp)
    target_include_directories(attr_names_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME attr_names COMMAND attr_names_test)
    # numeric fields: number parsing and ordering comparisons (query/numeric_compare.h)
    add_executable(regex_engine_test src/core/regex_engine_test.cpp)
    target_link_libraries(regex_engine_test PRIVATE pando_core)
    add_test(NAME regex_engine COMMAND regex_engine_test)
    add_executable(numeric_compare_test src/query/numeric_compare_test.cpp)
    target_include_directories(numeric_compare_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME numeric_compare COMMAND numeric_compare_test)
    add_executable(mv_fwd_test src/index/mv_fwd_test.cpp)
    target_link_libraries(mv_fwd_test PRIVATE pando_core)
    add_test(NAME mv_fwd COMMAND mv_fwd_test)

    add_executable(mv_stage1_executor_test src/index/mv_stage1_executor_test.cpp)
    target_link_libraries(mv_stage1_executor_test PRIVATE pando_core)
    add_test(NAME mv_stage1_executor COMMAND mv_stage1_executor_test)

    # EF-12: position sets (ranges / roaring), set operations, subcorpus definitions
    add_executable(position_set_test src/subcorpus/position_set_test.cpp)
    target_link_libraries(position_set_test PRIVATE pando_core)
    add_test(NAME position_set COMMAND position_set_test)

    add_executable(bitmap_index_test src/index/bitmap_index_test.cpp)
    target_link_libraries(bitmap_index_test PRIVATE pando_core)
    add_test(NAME bitmap_index COMMAND bitmap_index_test)

    add_executable(group_counts_test src/api/group_counts_test.cpp)
    target_link_libraries(group_counts_test PRIVATE pando_api)
    add_test(NAME group_counts COMMAND group_counts_test)
    add_executable(program_steps_test src/api/program_steps_test.cpp)
    target_link_libraries(program_steps_test PRIVATE pando_api)
    add_test(NAME program_steps COMMAND program_steps_test)
    add_executable(ffi_test src/api/ffi_test.cpp src/api/pando_ffi.cpp)
    target_link_libraries(ffi_test PRIVATE pando_api)
    add_test(NAME ffi COMMAND ffi_test $<TARGET_FILE:pando-index>
             ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
    add_executable(server_api_test src/api/server_api_test.cpp)
    target_link_libraries(server_api_test PRIVATE pando_api)
    add_test(NAME server_api COMMAND server_api_test $<TARGET_FILE:pando-index>
             ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)

    # Differential test: fast paths (S1 merge, dep bitset, seq probe) must return exactly
    # the same matches and totals as the generic executor (PANDO_FASTPATH=on|nomerge|off).
    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_Interpreter_FOUND)
        add_test(NAME fastpath_diff
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/fastpath_diff.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu
                --queries ${CMAKE_CURRENT_SOURCE_DIR}/test/fastpath_queries.txt)
        # The same on a generated corpus of 600k tokens (test/gen_test_corpus.py): crosses bitmap
        # chunks, dependency windows and partitions, long sentences, multivalue / kv_pipe attributes,
        # u and nested regions (extra queries in fastpath_queries_gen.txt). Only the modes whose
        # behaviour depends on corpus size (the sample covers all 13); -DPANDO_DIFF_ALL_MODES=ON for all.
        option(PANDO_DIFF_ALL_MODES "fastpath_diff_gen: all modes, not only the size-dependent ones" OFF)
        if(PANDO_DIFF_ALL_MODES)
            set(PANDO_DIFF_GEN_MODES "")
        else()
            set(PANDO_DIFF_GEN_MODES --modes on,off,mt,bmforce,packed)
        endif()
        add_test(NAME gen_test_corpus
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/gen_test_corpus.py
                ${CMAKE_CURRENT_BINARY_DIR}/gen_test_corpus.jsonl)
        set_tests_properties(gen_test_corpus PROPERTIES FIXTURES_SETUP gen_corpus)
        add_test(NAME fastpath_diff_gen
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/fastpath_diff.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --jsonl ${CMAKE_CURRENT_BINARY_DIR}/gen_test_corpus.jsonl
                --queries ${CMAKE_CURRENT_SOURCE_DIR}/test/fastpath_queries.txt
                --queries-extra ${CMAKE_CURRENT_SOURCE_DIR}/test/fastpath_queries_gen.txt
                ${PANDO_DIFF_GEN_MODES})
        set_tests_properties(fastpath_diff_gen PROPERTIES FIXTURES_REQUIRED gen_corpus)
        # Relation declarations (relation_decl.*): relation.head= measured by pando-index, a non-tree described as such
        add_test(NAME relation_decl
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/relation_decl_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # Optional index parts (index_optional.*): --lean, build-time part options, --upgrade removing / keeping off
        add_test(NAME lean_index
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/lean_index_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/deps_sample.conllu)
        # `:: match.<token attribute> op value` (MATCH-ATTR-FILTER): the same hits as the condition inside the token
        add_test(NAME match_token_attr
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/match_token_attr_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # Relation layers (relation_layer.*): enhanced deps as an inherit=head layer, >:deps / >:head:label counted
        add_test(NAME relation_layer
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/relation_layer_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/deps_sample.conllu)
        # Equivalence layers (equivalence_layer.*): =:coref over an attribute's classes, declared with --relation
        if(PANDO_MANATEE_DIALECT)
        add_test(NAME manatee_dialect_corpus
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/manatee_dialect_corpus_test.py
                    --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
    endif()
    add_test(NAME relation_events
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/discourse_layer_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
    # CoNLL-U read by pando-index and the same data as JSONL (deps, bare newpar/newdoc, meta::): the same index
    # `with`: an unknown linking attribute is an error with a hint; nothing linking the sides: a warning
    add_test(NAME with_conditions
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/with_conditions_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
    # a regex / %c / %d on a multivalue attribute: per component, never the joined "a|b" value
    add_test(NAME mv_component_match
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/mv_component_match_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
    add_test(NAME conllu_jsonl_parity
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/conllu_jsonl_parity_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
    add_test(NAME pmltq_sibling_chain
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/pmltq_sibling_chain_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
    add_test(NAME pmltq_aroot
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/pmltq_aroot_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
    add_test(NAME conllu_meta_values
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/conllu_meta_values_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
    add_test(NAME class_join
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/class_join_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --server $<TARGET_FILE:pando-server>)
    add_test(NAME token_group_sentences
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/token_group_sentences_test.py
                --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>)
    # `b:<s> … :: a.s_tuid = b.tuid` / `b.text_lang`: a region label's attributes; rows per source without a total
    add_test(NAME region_label_attrs
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/region_label_attrs_test.py
                --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>)
    add_test(NAME parallel_tabulate
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/parallel_tabulate_test.py
                --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>)
    add_test(NAME equivalence_layer
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/equivalence_layer_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/coref_sample.conllu)
        # A rebuild into the same folder must not keep dependency files derived from the earlier build
        add_test(NAME index_rebuild
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/index_rebuild_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # Persistent names: alignment with a token named by an earlier statement
        add_test(NAME persistent_names
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/persistent_names_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --server $<TARGET_FILE:pando-server>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/aligned.conllu)
        # a bare "string" without contr_form = one token (CQP)
        add_test(NAME bare_string
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/bare_string_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
        # a query syntax error says where it is ("at position N")
        add_test(NAME parser_error_position
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/parser_error_position_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
        # year / decade / century in :: filters through a named token (a.text_year)
        add_test(NAME date_func
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/date_func_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
        # explicit `within S` on single-token queries (flat, nested=, overlapping= S)
        add_test(NAME within_multi
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/within_multi_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
        # named region anchors in /query hits: span, id, token ids per region group
        add_test(NAME region_groups
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/region_groups_test.py
                --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>)
        # region correctness (dev/REGION-JOINS-PLAN.md P0): inline clauses, fanout, zero-width,
        # token groups, loud errors for unbound anchors, TIGER category attribute
        add_test(NAME region_p0
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/region_p0_test.py
                --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>
                --pando $<TARGET_FILE:pando>)
        # input readers: vertical <s …> attributes, <x/>, escaped values, header columns, unclosed tags
        # (Manatee's encodevert ranges); JSONL without heads gets no relation.head
        add_test(NAME vertical_reader
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/vertical_reader_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
        # restricted `count by` (P4.1b / P4.13 / P4.14 / P4.15): ground truth from a generated corpus,
        # per-hit routes, fast paths off and forced partitions must all agree
        add_test(NAME restricted_count
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/restricted_count_test.py
                --pando-index $<TARGET_FILE:pando-index> --pando $<TARGET_FILE:pando>)
        # dependency subtrees as bindings (P0b): `:: np:dep_subtree(n)`, subtree in hits, gaps()
        add_test(NAME subtree
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/subtree_test.py
                --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>
                --pando $<TARGET_FILE:pando>)
        # A = q again with the same query reuses the session's set ("reused": [...])
        add_test(NAME named_reuse
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/named_reuse_test.py
                --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # dcoll … by attr, attr2: attr2 tallied per collocate; JSON request escapes decoded
        add_test(NAME dcoll_breakdown
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/dcoll_breakdown_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --server $<TARGET_FILE:pando-server>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # dcoll descendants: once per node and occurrence, nested nodes; ends on a damaged index (cycles of heads)
        add_test(NAME dcoll_descendants
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/dcoll_descendants_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # dcoll scores compare with the collocate's frequency in the relation (or, asked for, in the corpus)
        add_test(NAME dcoll_totals
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/dcoll_totals_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --server $<TARGET_FILE:pando-server>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # P6.4: the server's result cache changes no answer (aligned: persistent names)
        add_test(NAME result_cache
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/result_cache_test.py
                --server $<TARGET_FILE:pando-server> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/aligned.conllu)
        # aligned `with` queries: joins == brute force; pando-server /query pairs, paged from one result
        add_test(NAME parallel_join
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/parallel_join_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --server $<TARGET_FILE:pando-server>)
        # geolocations: lat(), lon(), geodist() in filters and fields, geocell() as a field (CLI and server)
        add_test(NAME geo_functions
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/geo_functions_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>)
        # `t.cpos` (region start) in tabulate and count fields, with tcnt(t) its extent
        add_test(NAME region_cpos
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/region_cpos_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
        # user overlays in <index>/overlays/ merged by pando-server; stale ones left out
        add_test(NAME overlay_server
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/overlay_server_test.py
                --pando-index $<TARGET_FILE:pando-index> --server $<TARGET_FILE:pando-server>)
        # alignment filters on an earlier statement's label (`eo.s_tuid = ang.s_tuid`,
        # `eo.upos = ang.upos`) == brute force: region sets, id sets, components, missing values
        add_test(NAME cross_statement_align
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/cross_statement_align_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
        # P7.8: coll / dcoll via the hit sink and page-only tabulate = over all hits
        add_test(NAME coll_sink
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/coll_sink_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --server $<TARGET_FILE:pando-server>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
    endif()

    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/index/dep_jsonl_alignment_test.cpp")
        add_executable(dep_jsonl_alignment_test src/index/dep_jsonl_alignment_test.cpp)
        target_link_libraries(dep_jsonl_alignment_test PRIVATE pando_core)
        add_test(NAME dep_jsonl_alignment COMMAND dep_jsonl_alignment_test)
    else()
        message(STATUS "Skipping dep_jsonl_alignment test; missing src/index/dep_jsonl_alignment_test.cpp")
    endif()
endif()

install(TARGETS pando_cwb_dialect
    ARCHIVE DESTINATION lib
    COMPONENT cwb_dialect)
install(TARGETS pando_manatee_dialect
    ARCHIVE DESTINATION lib
    COMPONENT manatee_dialect)
install(TARGETS pando_pmltq_dialect
    ARCHIVE DESTINATION lib
    COMPONENT pmltq_dialect)

if(PANDO_BUILD_SHARED)
    add_library(libpando SHARED src/api/pando_ffi.cpp src/api/server_capi.cpp)
    set_target_properties(libpando PROPERTIES
        OUTPUT_NAME "pando"           # produces libpando.so / libpando.dylib
        VERSION ${PROJECT_VERSION}
        SOVERSION 0
        # Hide all symbols by default; only the C API is exported
        C_VISIBILITY_PRESET hidden
        CXX_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN ON
    )
    target_link_libraries(libpando PRIVATE pando_api)
    target_compile_definitions(libpando PRIVATE PANDO_BUILDING_SHARED)
    install(TARGETS libpando LIBRARY DESTINATION lib)
    install(FILES src/api/pando_ffi.h src/api/server_capi.h DESTINATION include)
endif()

# HTTP API server (optional: requires FetchContent to get cpp-httplib)
add_executable(pando-server src/cli/server_main.cpp)
target_include_directories(pando-server PRIVATE ${httplib_SOURCE_DIR})
# httplib's listen backlog is 5: on a busy machine the connections beyond it were reset
# ("broken pipe") instead of waiting for a worker
target_compile_definitions(pando-server PRIVATE CPPHTTPLIB_LISTEN_BACKLOG=256)
target_link_libraries(pando-server PRIVATE pando_api)

if(BUILD_TESTING)
    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_Interpreter_FOUND)
        # P6.2: background totals, result cache, cancel / abandon (/query "total": "async")
        add_test(NAME server_jobs
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/server_jobs_test.py
                --server $<TARGET_FILE:pando-server> --pando $<TARGET_FILE:pando>
                --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # limits by tier ("tier" per request, --limits FILE, --trust-tier)
        add_test(NAME server_limits
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/server_limits_test.py
                --server $<TARGET_FILE:pando-server> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # /query "sample" / "shuffle" / "seed" (KonText random sample and shuffle)
        add_test(NAME server_sample
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/server_sample_test.py
                --server $<TARGET_FILE:pando-server> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # a port another server listens on is an error (no SO_REUSEPORT); a restart rebinds at once
        add_test(NAME server_port
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/server_port_test.py
                --server $<TARGET_FILE:pando-server> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # The result-format contract (contract/, wiki/Result-Format.md): every answer has its
        # stored shape and format_version; consumers test their readers on the stored answers
        add_test(NAME contract
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/contract/contract_test.py
                --server $<TARGET_FILE:pando-server> --pando-index $<TARGET_FILE:pando-index>)
        # EF-12 subcorpora: /subcorpus, "subcorpus" on /query and /run, use / within / set expressions,
        # statistics under use, against brute force (both encodings, fast paths off), the CLI
        add_test(NAME subcorpus
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/subcorpus_test.py
                --server $<TARGET_FILE:pando-server> --pando-index $<TARGET_FILE:pando-index>
                --pando $<TARGET_FILE:pando>)
        # dates (core/dates): every date function agrees on tabulate, count by, freq by and :: filters
        add_test(NAME dates_functions
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/dates_functions_test.py
                --server $<TARGET_FILE:pando-server> --pando-index $<TARGET_FILE:pando-index>)
        # P6.1: client sessions (stored hit sets, sort / count / pages without re-running)
        add_test(NAME server_sessions
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/server_sessions_test.py
                --server $<TARGET_FILE:pando-server> --pando-index $<TARGET_FILE:pando-index>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # Versioned index directories: --publish, --upgrade --publish, index_id, hot-swap reporting
        add_test(NAME publish
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/publish_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>
                --server $<TARGET_FILE:pando-server>
                --conllu ${CMAKE_CURRENT_SOURCE_DIR}/test/data/sample.conllu)
        # Dependency input that cannot be stored (heads beyond the sentence, over-long
        # sentences): a usable index and warnings, not a crash
        add_test(NAME jsonl_bad_deps
            COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/test/jsonl_bad_deps_test.py
                --pando $<TARGET_FILE:pando> --pando-index $<TARGET_FILE:pando-index>)
    endif()
endif()

# `cmake --install build [--prefix DIR]` (or ./install.sh): the commands, and the UD
# corpus builder as `pando-build-ud`
install(TARGETS pando pando-index pando-check pando-server RUNTIME DESTINATION bin)
install(PROGRAMS scripts/build_ud_corpus.py DESTINATION bin RENAME pando-build-ud)
