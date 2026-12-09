# Pando-CQL reference

This page collects the precise rules and details of pando-CQL. For a gentle introduction, start with
[PANDO-CQL.md](PANDO-CQL.md); this page assumes you know the basics from there. Other dialects
(`--cql cwb`, `--cql pmltq`, `--cql tiger`) are described in [Query-Language-and-CQL.md](Query-Language-and-CQL.md).

## Values and regular expressions

- **Quoted values** (`[form="the"]`) are compared as whole values. For compatibility with CWB and
  Manatee, a quoted value that contains regular-expression characters is a regular expression that
  must match the **whole** value: `[form=".*tion"]` finds words ending in *-tion*. The setting
  `strict_quoted_strings` turns this off, so quoted values are always literal (`".*tion"` is then the
  string *.\*tion*), also after `!=`.
- **Escapes.** A backslash keeps a special character literal inside a quoted pattern: `[form="\."]`
  is a full stop, `[form="\?"]` a question mark (`"."` alone is any one-character token, as in CWB).
  A value that is a single character with no meaning as a whole-token pattern (`"?"`, `"*"`, `"+"`,
  `"("`, `")"`, `"["`, `"]"`, `"{"`, `"}"`, `"|"`, `"\\"`) is that character.
- **Slash values** (`[form=/pan.*tion/]`) are plain regular expressions that match **anywhere** in the
  value: `/tion/` finds *conditional*. Anchor them yourself: `/tion$/`, `/^un/`.
- **`!=`** takes both forms and matches the tokens whose value does *not* match:
  `[lemma != ".*e.*"]` (whole value) and `[lemma != /e/]` (substring) both find lemmas without an *e*.
- **`!`** negates a whole condition: `[!(lemma="the" | upos="NOUN")]` = `[lemma!="the" & upos!="NOUN"]`;
  `[!lemma="be.*"]` = `[lemma!="be.*"]` (the CWB dialect accepts it too). `!` is not allowed on
  structural conditions; write `not child [...]`, `not next [...]`.
- **Regex engine.** With RE2 (the recommended build) the syntax is RE2's, a Perl/PCRE subset as in CWB
  and Manatee: `.` matches one character, including non-ASCII ones (`"h.t"` finds *hát*), `(?i)` makes a
  pattern case-insensitive (`[lemma="(?i)praha"]`, also written `"…"%c`; for a plain word `%c` is faster), classes like `\d`,
  `\w`, `[[:upper:]]` work. `\w`, `\d` and `\s` are ASCII only: for letters of any script write `\p{L}`
  (`\p{Han}`, `\p{Cyrillic}`, … work too). Backreferences and lookaround, which RE2 lacks, run on
  PCRE2 in UTF-8 mode with the same syntax and meaning: `[form="(.)\1"]` finds *走走* and *aa*. A
  pattern that takes exponential time there (`(a+)+\1$`) is stopped with an error naming the value.
  A build without RE2 runs every pattern on PCRE2; there is no byte-wise `std::regex` fallback.
- **How a regex is evaluated.** A regex on an attribute is matched once per query against the
  attribute's lexicon (its distinct values), not per token. A literal prefix (`un.*`) narrows that to a
  range of the sorted lexicon; a literal the value must contain (`.*ung`, also with `%c` or `(?i)`) is
  checked before the regex; a large lexicon is scanned by several threads. On a 38M-token corpus with
  3.1M word forms `[form=".*ung"]` takes about 20 ms, `[form="[A-Z].*"]` (no literal) about 150 ms on two
  cores. The set of lexicon entries a pattern matches is kept per corpus, so the page, the background
  total and later pages of the same query do not scan again.
- **Comparing values: `<`, `<=`, `>`, `>=`.** Values compare as strings (byte order: `"100" < "50"`),
  unless the field is declared **numeric** in the index (corpus.info `numeric=`, JSONL header
  `"numeric": [...]`, `pando-index --numeric score,s_len`, TEITOK settings `numeric="1"`). On a numeric
  field two numbers compare as numbers: `[s_len > 9]` finds 10 and 100, not 9. A value that is not a
  number (`_`, an empty value, text) is still compared as a string, also on a numeric field. A number
  is an optional sign, digits and an optional decimal part (`-3`, `2.5`, `007`); `1e3` and `1,5` are not.
  `=` and `!=` stay exact string comparisons everywhere (as in CWB and Manatee). The same holds for
  region attributes in brackets (`[s_len > 9]`), after `::` (`:: match.s_len > 9`) and in `within s
  having [...]`. For a number comparison on any field, declared or not, use `int()` after `::`.

## Case and diacritics: `%c`, `%d`, `%cd`

The flags work on literal comparisons and on UTF-8: `[form="řeka" %c]` finds *Řeka*, *řeka* and *ŘEKA*,
`[form="zena" %cd]` also *Žena*. Folding covers Latin (including Central European letters), Greek and
Cyrillic; as in Unicode decomposition, letters such as *ø*, *ł*, *æ* and *ß* have no accent to remove.
After a regular expression `%c` makes it case-insensitive (`[lemma="prah.*"%c]` is `[lemma="(?i)prah.*"]`,
as in CQP; pando 0.4.11 and older ignored it there); `%d` does not apply to a regular expression. Indexes built before this folding (October 2026)
get their lookup files from `pando-index --upgrade`; until then `%c` / `%d` still work, more slowly.
`sort … by attr %c|%d|%cd` uses the same folding.

## Repetitions

`?` (0–1), `*` (0 or more), `+` (1 or more), `{m,n}`, `{m}`, `{m,}` follow a query token.

- Repetition of a **single** token uses **maximal contiguous** stretches: one hit per uninterrupted
  run of tokens that each satisfy the condition; shorter sub-spans inside that run are not returned as
  separate hits. `*` uses the same maximal-run logic as `+` for non-empty spans; a minimum of 0 only
  affects the lower bound. A pure zero-token match is not returned as a hit.
- A run longer than the maximum (the engine's practical cap, e.g. 100 for bare `+`/`*`) is split into
  consecutive tiles of at most that many tokens.
- A dependency operator (`<`, `>`, `<<`, `>>`) cannot involve a repeated token: next to
  `[upos="ADJ"]*` it would be unclear which token it relates, and with zero repetitions it would relate
  the neighbouring token. Such a query is an error; use a relation inside the token instead
  (`[upos="NOUN" & child [upos="ADJ"]]`).

## Quoted words and contractions

`"the"` on its own is short for a token query on the form, `/the.*/` for its regex variant.

In TEITOK and UD a contraction is often described on two levels (surface *aux* vs. underlying *à* +
*les*). Pando does not keep a second token layer: the parts are normal tokens, and for a multi-word
token (a CoNLL-U range line) the indexer adds a `contr` region over those tokens with a mandatory
`form` attribute holding the surface string (*can't*, *aux*). A quoted word therefore expands to a
one-or-more repetition so that one hit can cover the parts of a contraction:

```text
"can't"  →  [form="can't" | contr_form="can't"]+
/can.*t/ →  [form=/can.*t/ | contr_form=/can.*t/]+
```

In the sample corpus, sentence `sample-en_p6-s1` (*I can't believe it.*) has *can't* as a multi-word
token (lemmas `can` + `not`, surface `can` + `n't`, `contr_form="can't"`): `"can't"` finds both its
parts as one hit, as well as *can't* stored as a single token. Side-effect: `"had"` in *John had had
enough* gives the two *had* as one hit. A corpus without contractions (no `contr_form`) has no such
spans: `"the"` is just `[form="the"]` as in CWB (*the the* gives two hits). An explicit repetition
(`"the"{2}`) stays as written.

## Dependency relations

| operator | meaning |
| --- | --- |
| `A < B` | A is a dependent (child) of B |
| `A > B` | A is the head (parent) of B |
| `A << B` | A is a descendant of B |
| `A >> B` | A is an ancestor of B |
| `A !> B` | A without such a dependent B (B is not part of the hit) |
| `A !< B` | B without such a dependent A (A is not part of the hit) |
| `A ~ B` | A and B have the same head (two different words; a root has none) |

`~` lets one head have several dependents in the hit: `v:[upos="VERB"] > s:[deprel="nsubj"] ~
o:[deprel="obj"] ~ i:[deprel="iobj"]` is a verb with a subject, an object and an indirect object, one hit
per combination of them; the last dependent can continue the chain (`… ~ i > x:[…]`). It takes no
layer (`~:deps` is an error): it is the basic tree's same head.

The token excluded by `!>` or `!<` is not in the hit, so nothing else can be attached to it:
`[upos="VERB"] !> [deprel="obj"] > [deprel="advmod"]` is an error. Say what is meant with a restriction:
`[upos="VERB" & not child [deprel="obj"]] > [deprel="advmod"]` (a verb without an object, with an
adverb) or `[deprel="obj" & not parent [upos="VERB"]] > [deprel="advmod"]` (an object not under a
verb). The same holds for the right-hand token of `!=:layer`. A chain may continue from the token that
stays: `[upos="VERB"] > [deprel="advmod"] !> [deprel="obj"]`.

Sequence and dependency relations can be mixed in one chain; each operator relates the two tokens next
to it. Inside a token, relations are written as restrictions (PML-TQ style): `child [...]`,
`parent [...]`, `ancestor [...]`, `descendant [...]`, `sibling [...]`, and the order relations
`next [...]` / `prev [...]` (the token directly after / before), `after [...]` / `before [...]` (any later /
earlier token in the same sentence; they need `<s>` regions). All can be negated with `not` and counted:
`count(child [upos="ADJ"]) >= 3`, `count(after [upos="PUNCT"]) >= 2`. Only directly before `[` are
these words relations, so an attribute called `next` or `after` can still be queried as `[after="x"]`.
For "a verb without a subject" use `[upos="VERB" & not child [deprel="nsubj"]]`.

## Feature fields (`feats/Feature`)

Attributes declared `kv_pipe` hold `Key=Value|Key=Value` strings, as UD `feats`. `[feats/Number="Plur"]`
matches a token whose feats contain `Number=Plur`; `feats/Number` works wherever an attribute does
(`count by feats/Number`, `tabulate a.feats/Number`). The declaration decides, not the name: every
`kv_pipe` attribute takes `col/Key` the same way (`feats` is one by default, also in indexes without the
declaration). `=`, `!=` and regex (`[feats/Case=/Nom|Acc/]`) work on the value; a token without the key
reads as `_`. `col/Key` on an attribute that is not declared `kv_pipe` is an error.

## Regions

Region attributes are written `struct_attr` (structure, underscore, attribute): `text_genre`, `s_id`.

| form | meaning |
| --- | --- |
| `[text_genre="Book"]` | the token is inside a region with that attribute |
| `<text genre="Book"> []` | the token is the first token of such a region (attributes optional) |
| `[] </s>` | the token is the last token of a sentence |
| `a:[] :: a.text_genre = "Book"` | the named token is inside such a region |
| `[] :: text_lang = "Dutch"` | short for `:: match.text_lang = "Dutch"` (the name must contain `_`) |
| `[] within text_genre="Book"` | the whole match is inside one such region (attributes optional) |
| `[] within s having [form="cat"]` | … inside a sentence that also contains *cat* (Manatee) |
| `[] containing s` | the match contains a whole sentence |
| `[] containing subtree [upos="NOUN"]` | the match contains a whole dependency subtree headed by a noun |
| `not within`, `not containing` | negations; the Manatee spelling `within <s/>` is accepted |

- **Anchors attach to tokens.** A start anchor `<x>` attaches to the token after it, an end anchor
  `</x>` to the token before it. An anchor with no token to attach to is an error (`[form="the"] <s>`),
  except a single named region on its own (see below). `<s> [lemma="cat"] </s>` is a sentence that
  consists of the single word *cat*; for *cat* anywhere in a sentence use `[lemma="cat"] within s`.
- **Zero-width regions** (no tokens, e.g. pauses between words) work with anchors:
  `[form="the"] </pause>` (*the* followed by a pause), `<pause> [form="the"]` (a pause before *the*).
- **Super-region fallback.** An attribute that a region does not have is looked up on the region that
  contains it: `<s text_lang="Dutch">` uses `text_lang` of the enclosing text.
- **Index sidecars.** Region-attribute columns can carry reverse-index files (built by `pando-index`).
  They speed up equality in `::` filters and the planning of region conditions in tokens, without
  changing what matches; older indexes keep the same results with slower paths.
- An unknown structure after `containing` is an error.

## Named regions and derived bindings

- **Naming a region anchor** (`s:<s> [upos="VERB"]`) binds the region the anchor attached to, so it can
  be used after `::` (`:: s.s_sent_id = "s01"`) and in commands (`tabulate s.id`, `count by s.id`). In
  `tabulate` the part after `s.` is looked up on that structure first, then with the super-region
  fallback (`tabulate a.text_id` for `a:<article>`).
- **A region on its own.** A query consisting of one named region and conditions lists regions:
  `t:<text genre="Book">`, `np:<node cat="NP"> :: tcnt(np) > 5`, `n:<err>; count by n.type`. Only one
  region without a token is possible per query for now (relating independent regions is being added).
- **Derived bindings come after `::`**: `n:[deprel="nsubj"] :: np:dep_subtree(n) & tcnt(np) > 6`.
  `name:` binds, `=` compares. The subtree is the head and all its descendants, in sentence order; it
  need not be contiguous. `Name = dep_subtree(…)` as a query of its own is not supported.
- **Region functions** (in `::` and as `tabulate`/`count` fields):

| function | meaning |
| --- | --- |
| `tcnt(x)` | number of tokens in region or subtree `x` (0 for a zero-width region) |
| `gaps(x)` | number of breaks in `x`'s tokens: 0 = contiguous (regions always), > 0 = a non-projective subtree |
| `forms(x)`, `spellout(x, attr)` | the forms / the values of `attr` of `x`'s tokens, with `...` at gaps |
| `contains(a, b) = 1` | region `a`'s span contains region `b`'s span |
| `rchild(a, b) = 1` | nested regions with a parent index (`.par`): `b`'s parent is `a` |
| `rcontains(a, b) = 1` | nested regions with `.par`: `a` is `b` or one of its ancestors |

- **Several bindings per token.** When several regions of a nested or overlapping type start at the
  same token (an NP inside a clause), every possible binding gives a hit (fanout); the CLI option
  `--anchor-binding innermost` takes the smallest one instead.

## Multivalue attributes and overlapping regions

Attributes can be declared multivalue (values separated by `|`) and region types nested or
overlapping. That changes how conditions are read:

| query | interpretation |
| --- | --- |
| `genre="Book"` | *Book* is one of the values |
| `genre!="Book"` | *Book* is not one of the values |
| `genre=/B.+k/` | at least one value matches (each value on its own: a pattern never spans the `\|`) |
| `genre="book"%c` | one of the values is *book* in any case (`%d` likewise) |
| `genre!=/B.+k/`, `genre!="book"%c` | no value matches |
| `a.genre = b.genre` | the value sets of a and b share a value |
| `a.genre != b.genre` | they share no value |
| `node_type="NP"` | the token is in some node region of type NP |
| `within node_type="NP"` | the match stays within some NP |
| `count by genre` | each value is counted separately (totals can exceed the number of tokens) |
| `tabulate a.genre` | values joined by `\|` in text output, arrays in JSON |

"A value other than *Book*" needs a regex: `genre = /^(?!Book$).+/`.
`nvals(attr)` counts the non-empty `|`-separated values (for nested/overlapping region attributes: the
distinct values across all covering regions): `[nvals(genre) > 2]`, `:: nvals(a.wsd) > 1`. It works on
positional attributes, `feats/Feature` (0 or 1) and region attributes such as `text_genre`; an attribute
that is not multivalue and has no `|` counts 0 (empty or `_`) or 1.

## Token groups (stand-off annotation) and overlays

Discontinuous annotations (an error spread over two places, a split phrasal verb) are stored as
**token groups**: each member token carries the group id (`err_gid`) and the group's properties
(`err_code`), so `[err_code="SPLIT"]` is as fast as any token attribute. `<err code="SPLIT">` on its own
returns one hit per group with all its parts; `n:<err>; count by n.code` counts groups. Token groups
cannot be used with `within` / `containing`. `Over = [lemma="over"]; <err type="SPLIT"> where Over`
keeps the groups that contain a token of `Over` (resolved in the CLI).

**Overlay corpora** add annotation layers in a separate folder on top of a corpus; their groups are
queried as `<overlay-NAME-struct …>`, e.g. `<overlay-mine-mwe type="split-phrasal">`, and their
attributes as token attributes, `[overlay-mine-mwe-type="phrasal"]`. pando-server (and FQS) merge every
overlay in `<index>/overlays/NAME/` when they open the corpus; an overlay older than the index (the
corpus was reindexed) is left out until it is rebuilt. TEITOK custom layers (labels users add to
concordance lines) are kept there as `overlay-USER-cl-ATTRIBUTE`.

## Aligned corpora

TEITOK-style alignment uses a shared attribute (`tuid`, on sentences `s_tuid`, on paragraphs
`p_tuid`); for many-to-many alignment the ids are `|`-separated multivalues. A later query can refer to
a named token of an earlier one: `eng:[lemma="property"] :: eng.text_lang="English"` then
`nld:[upos="NOUN"] :: match.text_lang="Dutch" & eng.s_tuid = nld.s_tuid`. `[form="property"] with
[form="bezit"]` is the faster built-in form for sentence-aligned corpora. `count` and `freq` count the
aligned pairs, with fields from either side: `a:[form="said"] with b:[text_lang="Czech"] :: a.tuid =
b.tuid; count by a.form, b.lemma` gives how often each English form went with each Czech lemma. See
[Aligned-Corpora-and-Parallel-Queries.md](Aligned-Corpora-and-Parallel-Queries.md).

## Named queries and sessions

`Matches = …` names a result; an unnamed query is called `Last`. Names of queries and of query tokens
persist in the session (a pando-server client session or the server's shared program session), so a
later command can use them. When a program defines a name again with exactly the same query, the
session's result is reused instead of running the query again, and the answer lists it in
`"reused": ["Matches"]`; a changed query, a result sorted since, and the last statement of a program
run as usual.

## Subcorpora: `use` and `within S`

A subcorpus is a part of the corpus searched as a corpus of its own (KonText's subcorpora, CQP's
`use`), or used as a filter. It is defined by a query and kept as the positions it covers:

| definition | positions |
|---|---|
| `t:<text genre="fiction">`, `t:<text> :: t.text_year >= "1990"` | region-based (preferred): each region's span; stored as ranges |
| `[upos="NOUN"]` | token-based: the tokens, merged into runs; fragmented sets are stored as a compressed (roaring) bitmap |
| `(A) & (B)`, `(A) \| (B)`, `(A) - (B)` | intersection, union, difference of parenthesised definitions or names; `&` binds tighter than `\|` and `-` |

```
Fiction = t:<text genre="fiction">;            # a named query: also a subcorpus
Recent  = t:<text> :: t.text_year >= "2000";
Both    = (Fiction) & (Recent);                # a set expression defines a subcorpus
X = [lemma="go"] within Fiction;               # a filter: statistics of the whole corpus
use Both;                                      # from here on Both is the corpus
X = [lemma="go"]; freq X by lemma               # N = the tokens of Both
X = [lemma="go"] within Recent;                # N of Both, Recent a filter inside it
use;                                           # the whole corpus again
```

- **Hits:** a hit counts only when all its tokens are inside (Manatee's rule). A query of regions
  only (`s:<s>`) gives the regions with a part inside. The context shown with a hit is not cut.
- **`within S`** (also `not within S`) where `S` is a subcorpus or a named query, not a structure
  of the corpus (a structure with the same name wins; a set expression may not take a structure's
  name). It is a filter: `freq`, `coll`, `keyness` compare with the whole corpus.
- **`use S;`** (`use (definition);` too) holds for the rest of the session (a client session, or
  the server's shared `/run` session: use a client session or the request's `"subcorpus"` there);
  `use;` ends it. Under `use` the subcorpus *is* the corpus: `corpus_size` and ipm (`freq`), the
  per-group sizes of `freq by <region attribute>` (the part of each region inside), the
  collocates' frequencies and N (`coll`, `dcoll`; `dcoll`'s relation totals counted inside),
  and `keyness` without `vs` compares with the rest of the subcorpus.
- In both, window collocates and dependency relatives outside the subcorpus do not count.
- A named set keeps the subcorpus it was made under; answers report it as `"subcorpus"`
  ([Result-Format.md](Result-Format.md)).
- Definitions are pando-CQL (or begin with a language word: `CWB …`); a named query used as a
  subcorpus is its query on the whole corpus, whatever `use` was in effect when it ran.
- Resolved subcorpora are cached by index and definition (names expanded): defining one again,
  or using it in another session, does not run its query again. A reindex resolves it anew.
- pando-server: `"subcorpus": {"definition", "mode": "use" | "within", "name"}` on `/query` and
  `/run`, and `POST /subcorpus` to resolve one without a query ([CLI-Reference.md](CLI-Reference.md)).
  The `pando` command line: `--subcorpus DEF [--subcorpus-mode within] [--subcorpus-name N]`.

## Global functions

Used after `::`, mostly with named tokens:

| function | example | meaning |
| --- | --- | --- |
| `a < b`, `a > b` | `:: a > b` | token a comes after token b in the corpus |
| `a != b` | `:: a != b` | a and b are different tokens (two names in a chain may otherwise match the same token) |
| `distance` | `distance(a,b) < 5` | a is less than 5 tokens before b |
| `distabs` | `distabs(a,b) < 5` | a and b are less than 5 tokens apart |
| `strlen` | `strlen(a.lemma) = 3` | length of the value (characters) |
| `f` | `f(a.form) >= 100` | corpus frequency of the value |
| `year`, `century`, `decade` | `year(text_date) >= 2000` | of a date (see **Dates** below), when the date determines it; century of 2001 = 21 |
| `month`, `week`, `day` | `month(a.text_date) = 5` | the same, for a date of that precision (ISO week) |
| `earliest`, `latest` | `earliest(text_date) <= 1750 & latest(text_date) >= 1700` | the year of a date's first / last day (a range: its ends) |
| `lat`, `lon` | `lat(a.text_geo) > 50.5` | latitude / longitude of a location value (decimal degrees) |
| `geodist` | `geodist(a.text_geo, 50.08, 14.42) < 30` | distance in km to a point, or between two locations: `geodist(a.text_geo, b.text_geo)` |
| `nchildren`, `ndescendants`, `depth` | `nchildren(a) > 3` | dependency tree of token a (not regions) |
| `tcnt`, `gaps`, `contains`, `rchild`, `rcontains` | `tcnt(np) > 5` | regions and subtrees, see above |
| `nvals` | `nvals(a.wsd) > 1` | number of values of a multivalue attribute |
| `int` | `int(a.len) > 9`, `int(match.text_year) >= 2000` | the value as a whole number, as CWB's `int()` (decimals cut off); a value that is not a number fails the comparison |

Date functions accept `name.attr`, `match.attr` or a region attribute directly (`text_date`); they
also work as `count` / `group` / `freq` / `tabulate` fields, where `precision(text_date)` gives how
precise each date is.

**Dates.** A date is read as **EDTF** (ISO 8601-2, levels 0 and 1): `1945`, `1945-12`, `1945-12-02`
(a time after it is allowed: the date is the date as written, not converted to UTC), `1945?`
(uncertain), `1945~` (approximate), `1945%` (both), `196X` (a decade), `19XX` (a century),
`1985-04-XX`, seasons (`1985-21` spring … `1985-24` winter), years before 1 (`-0044` is 45 BC: year 0
is 1 BC) and of more than four digits (`Y170000`), and intervals `1712/1734`, with open or unknown
ends `../1734`, `1712/..`, `/1734`.
- Each date is the range of days it covers. A function gives a value only when the date determines
  it: `year(1712/1734)` has none, `century(1712/1734)` is 18, `year(196X)` has none,
  `decade(196X)` is 1960. `earliest()` and `latest()` give the range's years (none at an open end),
  so `earliest(d) <= 1750 & latest(d) >= 1700` is "could be from 1700–1750" and
  `earliest(d) >= 1700 & latest(d) <= 1750` "certainly from 1700–1750".
- `precision()` gives `day`, `month`, `season`, `year`, `decade`, `century`, `millennium` or
  `interval` (`A/B`), the names flexiconv's date conversion uses too.
- `century()` counts ordinally: 1501–1600 is the 16th, so `16XX` (1600–1699) has no century; before
  year 1 it is negative (`-1`: the 1st century BC). `decade()` rounds down (`-44` → -50).
- A value that is not EDTF is read as before: a leading four-digit year, and `YYYY-MM-DD` or
  `YYYY/MM/DD` (so `1945/12/02`, `1550s`, `1712-1734` give 1945-12-02, 1550 and 1712). Anything else
  (`02-12-1945`, `[1945]`, `XVI`, prose) is no date. Nothing else is guessed: other formats,
  calendars and written-out dates are converted to EDTF before indexing (flexiconv), where the
  conventions can be declared and checked.
- An answer whose date functions read such values says so in its warnings (`result.warnings`): per
  attribute, how many of its distinct values were read as before, how many are no date, and per
  function how many do not give what it asks, each with examples.

**Locations.** `lat`, `lon` and `geodist` read a location the way the date functions read a date:
from an attribute (`text_geo`, `a.text_geo`) holding `50.087,14.421` or `50.087 14.421` (latitude
first), a geo URI `geo:50.087,14.421`, or WKT `POINT(14.421 50.087)` (longitude first, as WKT has it).
A value that is not a location (or out of range) gives no value, so the hit does not pass a filter.
Numbers may have decimals (`lat(text_geo) > 49.5`). As `tabulate` / `count` fields they give the
value (km to the metre for `geodist`), and **`geocell(x, step)`** gives the grid cell of `step`
degrees a location falls in, as its centre: `count by geocell(text_geo, 0.5)` counts hits per
half-degree cell (`50.25,14.25`), for maps of corpora with many places.

## Commands

For a named query `M` (default: the last one):

| command | meaning |
| --- | --- |
| `cat [M] [from [to]]` | a page of the hits in their current order (after `sort`: sorted); `from`/`to` as in CQP |
| `size [M]` | number of hits |
| `count [M] by att [%c\|%d\|%r] [on from..to]+` / `group` | frequency per value (combinations for several attributes); with a region attribute also the relative frequency |
| `freq [M] by att [%c\|%d\|%r] [on from..to]` | as count, in instances per million |
| `tabulate [M] [from n] att+` | a table; fields include `a.attr`, `a.cpos` (corpus position; for a region binding `t.cpos` is where it starts, with `tcnt(t)` its length), date functions, `tcnt(x)`, `gaps(x)`, `forms(x)`, `spellout(x, attr)` |
| `sort [M] by att [%c\|%d\|%r] [on from..to]` | sort the hits (in place) |
| `filter [M] [not] by F [on from..to] [rank N] [excluding match]` | keep (`not`: drop) the hits of M with a match of F in a window (in place) |
| `shuffle [M] [seed N]` | the hits in random order (in place) |
| `sample [M] N [seed S]` | N random hits of M, in M's order (in place; all when fewer) |
| `stats avg(expr), median(expr) [by att+]` | numeric aggregates per group |
| `raw [M]` | one line per hit with corpus positions and forms |
| `coll [M] by att` | collocations in a window |
| `dcoll [M] [rels] by att[, att2]` | dependency collocations; `rels`: deprels, `head`, `children`, `descendants`; `att2` is tallied per collocate |
| `keyness [M] [vs N] by att` | values overrepresented in M vs. the rest of the corpus or vs. N (log-likelihood G²) |

- `sort M by form` sorts on the first token of each hit; `on from..to` sorts on a range:
  `on match..matchend` (whole hit), `on matchend[1]..matchend[5]` (right context),
  `on match[-1]..match[-5]` (left context, nearest first); `from`/`to` are `match`, `matchend` or a
  token label with an optional offset. Each field compares bytewise (as CQP and Manatee: `!` < `1789` <
  `vi`; count tables order equal counts with numbers first). Flags combine: `%c` case, `%d`
  diacritics, `%r` retrograde (each token's value read backwards, to sort by word endings: `%cr`).
  Equal keys keep corpus order. The CWB dialect sorts on the whole hit by default, as CQP does.
- `count M by form on match[-1]..match[-1]` counts a context position (the word before the hit);
  a range is the tokens' values joined with a space, read from `from` to `to` (`on match[-3]..match[-1]`:
  the three words to the left, left to right); positions outside the corpus are clamped. Also for
  `group` and `freq`, and beside other fields (`count by form on match[-1], lemma`).
- `filter M by F on match[-5]..matchend[5]` keeps the hits of M that have a match of F wholly inside the
  window (Manatee's positive filter, KonText's p/n filter): the window is the corpus positions `from` to
  `to` (anchors as for `sort`; default `match..matchend`), across sentence boundaries; `rank N` (N ≥ 1, or
  ≤ -1 counted from the right): at least |N| such matches (default 1); `rank 0`: a match of F spanning
  exactly the window; `excluding match`: matches of F that overlap the hit do not count. `not by` drops
  them instead. F is kept in memory (the session's size limit applies to it).
- `sort`, `filter`, `shuffle` and `sample` change M in place and answer with M's first page; later
  `cat M`, `size M`, `count M by …` and `/query` with `"from": "M"` see the result, and they chain in any
  order: `filter A by F on match[-1]; filter A not by G on match[-3]..match[-1]; sort A by form; cat A 0 9`.
  `A = q` again gives q's whole result, not the changed set. `seed N` makes the order reproducible.
- In the Manatee and CWB dialects a program's queries (`[…]`, `Name = […]`) are read in the dialect and
  its commands as pando-CQL: `MANATEE A = [lemma="dog"]; F = [upos="ADJ"]; filter A by F on match[-1]; size A`.
- `cat M` shows a page of M (the `offset` / `limit` settings) in its current order: corpus order,
  or the sorted order after `sort M by …`. `cat M 20 29` shows hits 20 to 29 (numbered from 0, as
  in CQP); `cat M 20` a page from hit 20 (CQP shows every hit to the end). It returns the same page
  as pando-server's `/query` with `"from": "M"`. Example: `A = [lemma="go"]; sort A by lemma on
  match[-1]..match[-1]; cat A 0 49` (the first 50 hits, sorted on the lemma of the word before).
- `tabulate M 0 100 a.lemma, a.form` tabulates the first 100 hits.
- `stats`: values that are not numbers are skipped per metric (`n_valid`); the bucket size is
  `n_total`. Example: `a:[]; stats avg(strlen(a.form)), median(strlen(a.form)) by a.text_id`.
- Collocation and keyness measures, windows, minimum frequency and result counts are settings
  (below) or command-line flags (`--window`, `--measures`, `--min-freq`, `--max-items`).

## Settings

In interactive mode `set name value` changes a setting and `show settings` lists them; the names are
those of the command-line flags without `--`.

| setting | default | meaning |
| --- | --- | --- |
| context | 5 | KWIC context width in tokens |
| left / right | 5 | left / right context and collocation window |
| window | 5 | left and right at once |
| limit | 20 | maximum results shown (hits, collocates, keywords) |
| sample | 0 | random sample of this many hits (0: all) |
| seed | 0 | random seed for `sample` (0: new each time) |
| offset | 0 | skip the first N results |
| measures | logdice | association measures for coll/dcoll/keyness (logdice, mi, mi3, tscore, ll, dice) |
| min-freq | 5 | minimum co-occurrence frequency for collocations |
| coll-count | occurrences | `hits`: a collocate counts at most once per hit (as Manatee / KonText) |
| attrs | (all) | token attributes shown in output |
| anchor-binding | fanout | `innermost`: one binding per anchor (CLI) |

## Corpus information and management

| command | meaning |
| --- | --- |
| `drop M` | drop a named query (or `drop all`) |
| `show named` | named queries and token names |
| `show attributes` | token attributes |
| `show regions [TYPE]` | region structures, or the regions of TYPE with their attributes |
| `show values ATTR` | values with counts (`|`-separated values split) |
| `show info` | corpus overview |
| `show settings` | current settings |

## Limitations

- A query is one sequence: `|` between sequences (`[a] [b] | [c]`) and groups of tokens
  (`([a] [b])+`) are not pando-CQL and give an error saying so; `|` inside a token works. The
  Manatee dialect expands both into sequences: `MANATEE ([upos="ADJ"] [upos="NOUN"]){1,2}`.
- `containing` takes a region or `subtree [ … ]`, not a token pattern (CQP `<s/> containing
  [lemma="x"]`): the sentences that contain such a token are `s:<s> within s having [lemma="x"]`.
- Only one region without a token per query (see Named regions).
