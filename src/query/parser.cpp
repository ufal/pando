// Part of pando core: replaced on every update. For other query syntaxes use the --cql front-ends; for a
// missing operator open an issue naming it (see AGENTS.md).
#include "query/parser.h"
#include "core/dates.h"
#include "query/condition_negate.h"
#include "query/negated_chain.h"
#include "query/quoted_string_pattern.h"
#include <cctype>
#include <stdexcept>
#include <algorithm>

namespace pando {

namespace {

void reject_ud_feats_dot_syntax(const std::string& attr, size_t pos) {
    if (attr.size() > 6 && attr.compare(0, 6, "feats.") == 0)
        throw std::runtime_error(
            "UD morphological features use feats/Feature (e.g. feats/Number=...), not feats.Feature; "
            "'.' is reserved for name.attr (token label or region binding). Error at position " +
            std::to_string(pos));
}


/// Field functions on geolocations (core/geo.h) in tabulate / count fields: name(args), the arguments
/// attribute specs (x, a.x) or numbers, written without spaces: "geocell(text_geo,0.5)". The name
/// is consumed, LPAREN is next.
bool is_geo_field_function(const std::string& low) {
    return low == "lat" || low == "lon" || low == "geodist" || low == "geocell";
}

std::string read_geo_field_call(Lexer& lexer, const std::string& low) {
    lexer.expect(TokType::LPAREN);
    std::string out = low + "(";
    bool first = true;
    while (lexer.peek().type != TokType::RPAREN) {
        Token t = lexer.next();
        std::string arg;
        if (t.type == TokType::NUMBER) {
            arg = t.text;
        } else if (t.type == TokType::IDENT) {
            arg = t.text;
            if (lexer.peek().type == TokType::DOT) {
                lexer.consume();
                arg += "." + lexer.expect(TokType::IDENT).text;
            }
        } else {
            throw std::runtime_error(low + "(...): expected an attribute or a number");
        }
        out += (first ? "" : ",") + arg;
        first = false;
        if (lexer.peek().type == TokType::COMMA) lexer.consume();
        else if (lexer.peek().type != TokType::RPAREN) throw std::runtime_error(low + "(...): expected ',' or ')'");
    }
    lexer.expect(TokType::RPAREN);
    return out + ")";
}

} // namespace

Parser::Parser(const std::string& input, ParserOptions opts)
    : input_(input), lexer_(input), opts_(opts) {}

Statement Parser::parse_statement_with_source() {
    const size_t begin = std::min(lexer_.peek().pos, input_.size());
    Statement st = parse_statement();
    const size_t end = std::max(begin, std::min(lexer_.peek().pos, input_.size()));
    std::string src = input_.substr(begin, end - begin);
    if (st.has_query && !st.name.empty()) {
        const size_t eq = src.find('=');
        if (eq != std::string::npos) src = src.substr(eq + 1);
    }
    const size_t a = src.find_first_not_of(" \t\r\n");
    const size_t b = src.find_last_not_of(" \t\r\n");
    st.source = a == std::string::npos ? std::string() : src.substr(a, b - a + 1);
    return st;
}

// CQP / Manatee forms pando-CQL leaves to the Manatee dialect, which expands them into sequences
static std::string groups_message() {
    return "groups of tokens `( … )` are not pando-CQL: pando-CQL repeats single tokens "
           "(`[upos=\"ADJ\"]{1,2} [upos=\"NOUN\"]`); the Manatee dialect expands groups into their "
           "sequences: `MANATEE ([upos=\"ADJ\"] [upos=\"NOUN\"]){1,2}`, `MANATEE ([…] […] | […])`";
}
static std::string alternatives_message() {
    return "alternatives between sequences are not pando-CQL: use [a | b] inside one token, or the "
           "Manatee dialect, which expands them: `MANATEE [a] [b] | [c]`";
}

// An error that does not say where it is gets the position of the token the parser stopped at (the
// message may end with a hint, so the position is appended, as "at position N").
static std::runtime_error with_stop_position(const std::runtime_error& e, Lexer& lexer) {
    const std::string msg = e.what();
    if (msg.find(" at position ") != std::string::npos) return e;
    try {
        return std::runtime_error(msg + " at position " + std::to_string(lexer.peek().pos));
    } catch (...) {
        return e;   // the lexer itself failed: its error is the one to report
    }
}

Program Parser::parse() {
  try {
    return parse_program();
  } catch (const std::runtime_error& e) {
    throw with_stop_position(e, lexer_);
  }
}

Program Parser::parse_program() {
    Program prog;
    prog.push_back(parse_statement_with_source());
    while (lexer_.peek().type == TokType::SEMI) {
        lexer_.consume();
        if (lexer_.peek().type == TokType::END) break;
        prog.push_back(parse_statement_with_source());
    }
    // Anything left over is an error, never silently ignored (`[a] | [b]` used to
    // run as `[a]`).
    const Token rest = lexer_.peek();
    if (rest.type != TokType::END) {
        std::string hint;
        if (rest.type == TokType::PIPE)
            hint = " (" + alternatives_message() + ")";
        else if (rest.type == TokType::LPAREN)
            hint = " (" + groups_message() + ")";
        throw std::runtime_error(std::string("Unexpected ") + toktype_name(rest.type) + " at position " +
                                 std::to_string(rest.pos) + hint);
    }
    return prog;
}

bool Parser::is_command_keyword(const std::string& text) {
    static const std::vector<std::string> cmds = {
        "count", "group", "sort", "freq", "coll", "dcoll",
        "cat", "size", "arf", "raw", "show", "tabulate", "describe", "stats", "keyness", "set", "drop",
        "filter", "shuffle", "sample"
    };
    std::string lower = text;
    std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);
    return std::find(cmds.begin(), cmds.end(), lower) != cmds.end();
}

Statement Parser::parse_statement() {
    Statement stmt;
    Token t = lexer_.peek();

    // Check for command keywords
    if (t.type == TokType::IDENT && is_command_keyword(t.text)) {
        stmt.has_command = true;
        stmt.command = parse_command();
        return stmt;
    }

    // Check for named query: IDENT "=" query
    // We need to look ahead: IDENT followed by "=" (not "==" which doesn't exist,
    // but "=" when not inside brackets is assignment)
    if (t.type == TokType::IDENT) {
        // Save state — peek ahead
        Token t1 = lexer_.next();   // consume IDENT
        Token t2 = lexer_.peek();
        if (t2.type == TokType::EQ) {
            // Check it's not an attribute condition by looking if next-next is
            // "[" or '"' or IDENT:  — these start a token expression.
            // Actually, named query is: IDENT = <token_query>
            // A token query starts with [, ", or IDENT (label)
            lexer_.consume(); // consume =
            Token t3 = lexer_.peek();
            if (t3.type == TokType::LBRACKET || t3.type == TokType::STRING
                || t3.type == TokType::IDENT || t3.type == TokType::REGION_START) {
                stmt.name = t1.text;
                stmt.has_query = true;
                // `Name = dep_subtree(src)`: a subtree is a binding derived from a token
                // of the same query, not a query of its own
                if (t3.type == TokType::IDENT && t3.text == "dep_subtree")
                    throw std::runtime_error(
                            "`" + t1.text + " = dep_subtree(…)` is not supported: bind the subtree after "
                            "`::` in the query that finds its head, e.g. "
                            "`n:[deprel=\"nsubj\"] :: np:dep_subtree(n) & tcnt(np) > 6`");
                stmt.query = parse_token_query();
                return stmt;
            }
            // Otherwise, put tokens back conceptually — this is tricky.
            // For simplicity, treat as error or try reparse.
            throw std::runtime_error("Unexpected token after '=' at position " +
                                     std::to_string(t3.pos));
        }
        // Not a named query — it's a label:token_expr or just a token query
        // We consumed t1, but the lexer doesn't support pushback of consumed tokens.
        // Workaround: create a synthetic token and inject it.
        // Actually, let's restructure: re-construct state.
        // The IDENT we consumed might be a label for a token, or part of a command.
        // Since we already checked commands above, this must be a label.
        // We'll handle it in parse_token_query.

        // We need to "unconsume" t1. Since our lexer is simple, we'll
        // reconstruct by treating t1 as the first part of the token query.
        // Let's just handle the label case directly here.
        stmt.has_query = true;

        // t1 is an IDENT, t2 could be ":" (label) or "[" (start of expression after whitespace)
        if (t2.type == TokType::COLON) {
            // Label: IDENT ":" token_expr ...
            lexer_.consume(); // consume ":"
            QueryToken qt = parse_token_expr();
            qt.name = t1.text;
            stmt.query.tokens.push_back(std::move(qt));
        } else {
            // The IDENT might be a bare string? Not in CQL.
            // More likely: it was just whitespace separation and we need a [ next.
            throw std::runtime_error("Unexpected identifier '" + t1.text +
                                     "' at position " + std::to_string(t1.pos));
        }

        // Continue parsing the rest of the chain
        QueryRelation rel;
        while (try_parse_relation(rel)) {
            stmt.query.relations.push_back(rel);
            stmt.query.tokens.push_back(parse_token_expr());
        }

        // Structural clauses: within, not within, containing, not containing
        while (lexer_.peek().type == TokType::IDENT) {
            const std::string& kw = lexer_.peek().text;
            if (kw == "within") {
                lexer_.consume();
                parse_within_clause(stmt.query);
            } else if (kw == "not") {
                Token not_tok = lexer_.next();
                Token next = lexer_.peek();
                if (next.type == TokType::IDENT && next.text == "within") {
                    lexer_.consume();
                    parse_within_clause(stmt.query, /*negated=*/true);
                } else if (next.type == TokType::IDENT && next.text == "containing") {
                    lexer_.consume();
                    parse_containing_clause(stmt.query, true);
                } else {
                    throw std::runtime_error("Expected 'within' or 'containing' after 'not' at position " +
                                             std::to_string(not_tok.pos));
                }
            } else if (kw == "containing") {
                lexer_.consume();
                parse_containing_clause(stmt.query, false);
            } else {
                break;
            }
        }

        // #12: Global filters
        if (lexer_.peek().type == TokType::DCOLON) {
            lexer_.consume();
            parse_global_filters(stmt.query);
        }

        // Check for parallel query: query1 with query2
        if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "with") {
            lexer_.consume();
            if (lexer_.peek().type == TokType::QUESTION) { lexer_.consume(); stmt.query.parallel_outer = true; }
            stmt.is_parallel = true;
            stmt.target_query = parse_token_query();
            if (lexer_.peek().type == TokType::DCOLON) {
                lexer_.consume();
                parse_global_filters(stmt.query);
            }
        }

        return stmt;
    }

    // Regular token query
    stmt.has_query = true;
    stmt.query = parse_token_query();

    // Check for parallel query: query1 with query2 [:: filters]
    if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "with") {
        lexer_.consume();
        if (lexer_.peek().type == TokType::QUESTION) { lexer_.consume(); stmt.query.parallel_outer = true; }
        stmt.is_parallel = true;
        stmt.target_query = parse_token_query();
        // Global filters (:: a.attr = b.attr) after `with` apply to source query
        if (lexer_.peek().type == TokType::DCOLON) {
            lexer_.consume();
            parse_global_filters(stmt.query);
        }
    }

    return stmt;
}

GroupCommand Parser::parse_command() {
    GroupCommand cmd;
    Token t = lexer_.next();
    std::string kw = t.text;
    std::transform(kw.begin(), kw.end(), kw.begin(), ::tolower);

    if (kw == "count") cmd.type = CommandType::COUNT;
    else if (kw == "group") cmd.type = CommandType::GROUP;
    else if (kw == "sort") cmd.type = CommandType::SORT;
    else if (kw == "freq") cmd.type = CommandType::FREQ;
    else if (kw == "coll") cmd.type = CommandType::COLL;
    else if (kw == "keyness") cmd.type = CommandType::KEYNESS;
    else if (kw == "stats") cmd.type = CommandType::STATS;
    else if (kw == "dcoll") {
        cmd.type = CommandType::DCOLL;
        // Optional leading groups: (QueryName), (on hubLabel), (via layer) — before anchor.relation / relations / by
        while (lexer_.peek().type == TokType::LPAREN) {
            lexer_.consume();
            if (lexer_.peek().type != TokType::IDENT)
                throw std::runtime_error("dcoll: expected query name, `on`, `via` or anchor.relation after `(`");
            std::string open = lexer_.peek().text;
            std::string open_low = open;
            std::transform(open_low.begin(), open_low.end(), open_low.begin(), ::tolower);
            if (open_low == "on") {
                lexer_.consume();
                std::string lab = lexer_.expect(TokType::IDENT).text;
                if (!cmd.dcoll_anchor.empty())
                    throw std::runtime_error("dcoll: duplicate `(on <label>)` / anchor already set");
                cmd.dcoll_anchor = std::move(lab);
            } else if (open_low == "via") {
                // `(via eff)`: the relatives over a relation layer
                lexer_.consume();
                if (!cmd.dcoll_layer.empty()) throw std::runtime_error("dcoll: duplicate `(via <layer>)`");
                cmd.dcoll_layer = lexer_.expect(TokType::IDENT).text;
            } else {
                std::string qn = lexer_.next().text;
                if (!cmd.query_name.empty())
                    throw std::runtime_error("dcoll: duplicate parenthesized match-set name");
                cmd.query_name = std::move(qn);
            }
            lexer_.expect(TokType::RPAREN);
        }
        // Syntax: dcoll [QueryName] [anchor.] rel1[, rel2, ...] by field[, field, ...]
        // Relations: "head" (go up), "descendants" (subtree), any other = deprel on children
        // Empty relations = all children (default)
        //
        // Disambiguation: if first IDENT is followed by DOT and then "by"/comma/relation,
        // it's an anchor (e.g. "a.head" → anchor=a, rel=head).
        // If first IDENT is followed by another IDENT that is "by", it's a query name.
        // Otherwise it's a relation name.
        auto is_builtin_dcoll_relation = [](std::string s) {
            std::transform(s.begin(), s.end(), s.begin(), ::tolower);
            return s == "head" || s == "children" || s == "descendants";
        };

        // Step 1: try to parse optional query name and/or anchor
        if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text != "by") {
            std::string first = lexer_.next().text;
            if (lexer_.peek().type == TokType::DOT) {
                // Could be anchor.relation (a.head) or query_name followed by something
                // Peek past DOT to see if it's a relation or "by"
                lexer_.consume(); // consume DOT
                if (lexer_.peek().type == TokType::IDENT) {
                    // a.head or a.amod — first is the anchor, next is a relation
                    cmd.dcoll_anchor = first;
                    cmd.relations.push_back(lexer_.next().text);
                } else {
                    // Malformed — treat first as query name, put DOT back? Can't.
                    // Just treat as query name and hope for the best
                    cmd.query_name = first;
                }
            } else if (lexer_.peek().type == TokType::IDENT &&
                       lexer_.peek().text == "by") {
                // "dcoll QueryName by ..." OR "dcoll children by ..." / "dcoll head by ..."
                // Prefer built-in relation keywords over query-name interpretation.
                if (is_builtin_dcoll_relation(first))
                    cmd.relations.push_back(first);
                else
                    cmd.query_name = first;
            } else if (lexer_.peek().type == TokType::COMMA ||
                       lexer_.peek().type == TokType::IDENT) {
                // "dcoll nsubj, obj by ..." — first is a relation
                cmd.relations.push_back(first);
            } else {
                // "dcoll head;" — first is a relation, nothing follows
                cmd.relations.push_back(first);
            }
        }

        // Step 2: parse remaining comma-separated relations before "by"
        while (lexer_.peek().type == TokType::COMMA ||
               (lexer_.peek().type == TokType::IDENT && lexer_.peek().text != "by")) {
            if (lexer_.peek().type == TokType::COMMA) lexer_.consume();
            if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text != "by") {
                cmd.relations.push_back(lexer_.next().text);
            } else break;
        }

        // Step 3: parse optional "by" field_list
        if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "by") {
            lexer_.consume();
            std::string field = lexer_.next().text;
            if (lexer_.peek().type == TokType::DOT) {
                lexer_.consume();
                field += "." + lexer_.expect(TokType::IDENT).text;
            }
            cmd.fields.push_back(field);
            while (lexer_.peek().type == TokType::COMMA) {
                lexer_.consume();
                field = lexer_.next().text;
                if (lexer_.peek().type == TokType::DOT) {
                    lexer_.consume();
                    field += "." + lexer_.expect(TokType::IDENT).text;
                }
                cmd.fields.push_back(field);
            }
        }
        return cmd;
    }
    else if (kw == "filter" || kw == "shuffle" || kw == "sample") {
        cmd.type = kw == "filter" ? CommandType::FILTER : kw == "shuffle" ? CommandType::SHUFFLE : CommandType::SAMPLE;
        auto peek_word = [&](const char* w) {
            return lexer_.peek().type == TokType::IDENT && lexer_.peek().text == w;
        };
        auto parse_seed = [&]() {
            if (!peek_word("seed")) return;
            lexer_.consume();
            const Token n = lexer_.expect(TokType::NUMBER);
            if (n.text.empty() || n.text[0] == '-') throw std::runtime_error(kw + ": the seed is a number >= 0");
            cmd.has_seed = true;
            cmd.seed = std::stoull(n.text);
        };
        // the set (optional: Last)
        if (lexer_.peek().type == TokType::IDENT && !peek_word("by") && !peek_word("not") && !peek_word("seed"))
            cmd.query_name = lexer_.next().text;
        if (cmd.type == CommandType::SHUFFLE) {
            parse_seed();
            return cmd;
        }
        if (cmd.type == CommandType::SAMPLE) {
            const Token n = lexer_.peek();
            if (n.type != TokType::NUMBER || n.text[0] == '-')
                throw std::runtime_error("sample: the number of hits to keep is missing (`sample A 100`)");
            lexer_.consume();
            cmd.sample_n = std::stoull(n.text);
            parse_seed();
            return cmd;
        }
        // filter
        if (peek_word("not")) { lexer_.consume(); cmd.filter_negative = true; }
        if (!peek_word("by"))
            throw std::runtime_error("filter: expected `by <query>` (`filter A by F on match[-5]..matchend[5]`)");
        lexer_.consume();
        cmd.filter_query = lexer_.expect(TokType::IDENT).text;
        auto parse_anchor = [&]() -> std::string {
            std::string a = lexer_.expect(TokType::IDENT).text;
            if (lexer_.peek().type == TokType::LBRACKET) {
                lexer_.consume();
                a += "[" + lexer_.expect(TokType::NUMBER).text + "]";
                lexer_.expect(TokType::RBRACKET);
            }
            return a;
        };
        while (lexer_.peek().type == TokType::IDENT) {
            if (peek_word("on")) {
                lexer_.consume();
                cmd.filter_from = parse_anchor();
                cmd.filter_to = cmd.filter_from;
                if (lexer_.peek().type == TokType::DOT) {
                    lexer_.consume();
                    lexer_.expect(TokType::DOT);
                    cmd.filter_to = parse_anchor();
                }
            } else if (peek_word("rank")) {
                lexer_.consume();
                cmd.filter_rank = std::stoi(lexer_.expect(TokType::NUMBER).text);
            } else if (peek_word("excluding")) {
                lexer_.consume();
                if (!peek_word("match")) throw std::runtime_error("filter: expected `excluding match`");
                lexer_.consume();
                cmd.filter_excluding_match = true;
            } else {
                break;
            }
        }
        return cmd;
    }
    else if (kw == "cat") cmd.type = CommandType::CAT;
    else if (kw == "size") cmd.type = CommandType::SIZE;
    else if (kw == "arf") cmd.type = CommandType::ARF;
    else if (kw == "raw") cmd.type = CommandType::RAW;
    else if (kw == "describe") {
        cmd.type = CommandType::DESCRIBE;
        cmd.tabulate_offset = 0;
        cmd.tabulate_limit = 1000;

        if (lexer_.peek().type == TokType::NUMBER) {
            cmd.tabulate_offset = std::stoull(lexer_.next().text);
            cmd.tabulate_limit = std::stoull(lexer_.expect(TokType::NUMBER).text);
            if (lexer_.peek().type == TokType::IDENT)
                cmd.query_name = lexer_.next().text;
            return cmd;
        }

        if (lexer_.peek().type == TokType::IDENT) {
            std::string first = lexer_.next().text;
            if (lexer_.peek().type == TokType::NUMBER) {
                cmd.query_name = first;
                cmd.tabulate_offset = std::stoull(lexer_.next().text);
                cmd.tabulate_limit = std::stoull(lexer_.expect(TokType::NUMBER).text);
            } else {
                cmd.query_name = first;
            }
            return cmd;
        }
        return cmd;
    }
    else if (kw == "tabulate") {
        cmd.type = CommandType::TABULATE;
        // CWB-style: tabulate [QueryName] offset limit field1[, field2, ...]
        // offset/limit optional; default limit 1000 when omitted (see ast.h).
        cmd.tabulate_offset = 0;
        cmd.tabulate_limit = 1000;

        auto parse_field_tail = [&]() {
            while (lexer_.peek().type == TokType::IDENT || lexer_.peek().type == TokType::COMMA) {
                if (lexer_.peek().type == TokType::COMMA) lexer_.consume();
                if (lexer_.peek().type != TokType::IDENT) break;
                std::string first = lexer_.next().text;
                std::string low = first;
                std::transform(low.begin(), low.end(), low.begin(), ::tolower);
                if (is_geo_field_function(low) && lexer_.peek().type == TokType::LPAREN) {
                    cmd.fields.push_back(read_geo_field_call(lexer_, low));
                    continue;
                }
                if ((low == "tcnt" || low == "gaps" || low == "forms" || low == "spellout"
                     || date_part_of_function(low))
                    && lexer_.peek().type == TokType::LPAREN) {
                    lexer_.consume();
                    std::string inner = lexer_.expect(TokType::IDENT).text;
                    if (low == "spellout") {
                        lexer_.expect(TokType::COMMA);
                        std::string attr = lexer_.expect(TokType::IDENT).text;
                        lexer_.expect(TokType::RPAREN);
                        cmd.fields.push_back("spellout(" + inner + "," + attr + ")");
                    } else {
                        if (lexer_.peek().type == TokType::DOT) {
                            lexer_.consume();
                            inner += "." + lexer_.expect(TokType::IDENT).text;
                        }
                        lexer_.expect(TokType::RPAREN);
                        cmd.fields.push_back(low + "(" + inner + ")");
                    }
                    continue;
                }
                std::string field = std::move(first);
                if (lexer_.peek().type == TokType::DOT) {
                    lexer_.consume();
                    field += "." + lexer_.expect(TokType::IDENT).text;
                }
                cmd.fields.push_back(field);
            }
        };

        // tabulate 0 100 a.form  (implicit Last)
        if (lexer_.peek().type == TokType::NUMBER) {
            cmd.tabulate_offset = std::stoull(lexer_.next().text);
            cmd.tabulate_limit = std::stoull(lexer_.expect(TokType::NUMBER).text);
            parse_field_tail();
            return cmd;
        }

        if (lexer_.peek().type == TokType::IDENT) {
            std::string first = lexer_.next().text;
            {
                std::string low = first;
                std::transform(low.begin(), low.end(), low.begin(), ::tolower);
                if (is_geo_field_function(low) && lexer_.peek().type == TokType::LPAREN) {
                    cmd.fields.push_back(read_geo_field_call(lexer_, low));
                    parse_field_tail();
                    return cmd;
                }
                if ((low == "tcnt" || low == "gaps" || low == "forms" || low == "spellout"
                     || date_part_of_function(low))
                    && lexer_.peek().type == TokType::LPAREN) {
                    lexer_.consume();
                    std::string inner = lexer_.expect(TokType::IDENT).text;
                    if (low == "spellout") {
                        lexer_.expect(TokType::COMMA);
                        std::string attr = lexer_.expect(TokType::IDENT).text;
                        lexer_.expect(TokType::RPAREN);
                        cmd.fields.push_back("spellout(" + inner + "," + attr + ")");
                    } else {
                        if (lexer_.peek().type == TokType::DOT) {
                            lexer_.consume();
                            inner += "." + lexer_.expect(TokType::IDENT).text;
                        }
                        lexer_.expect(TokType::RPAREN);
                        cmd.fields.push_back(low + "(" + inner + ")");
                    }
                    parse_field_tail();
                    return cmd;
                }
            }
            if (lexer_.peek().type == TokType::DOT) {
                lexer_.consume();
                cmd.fields.push_back(first + "." + lexer_.expect(TokType::IDENT).text);
                parse_field_tail();
                return cmd;
            }
            if (lexer_.peek().type == TokType::NUMBER) {
                cmd.query_name = first;
                cmd.tabulate_offset = std::stoull(lexer_.next().text);
                cmd.tabulate_limit = std::stoull(lexer_.expect(TokType::NUMBER).text);
                parse_field_tail();
                return cmd;
            }
            if (lexer_.peek().type == TokType::IDENT) {
                std::string second = lexer_.next().text;
                if (lexer_.peek().type == TokType::DOT) {
                    cmd.query_name = first;
                    lexer_.consume();
                    cmd.fields.push_back(second + "." + lexer_.expect(TokType::IDENT).text);
                    parse_field_tail();
                    return cmd;
                }
                {
                    std::string low2 = second;
                    std::transform(low2.begin(), low2.end(), low2.begin(), ::tolower);
                    if (is_geo_field_function(low2) && lexer_.peek().type == TokType::LPAREN) {
                        cmd.query_name = first;
                        cmd.fields.push_back(read_geo_field_call(lexer_, low2));
                        parse_field_tail();
                        return cmd;
                    }
                    if ((low2 == "tcnt" || low2 == "gaps" || low2 == "forms" || low2 == "spellout"
                         || date_part_of_function(low2))
                        && lexer_.peek().type == TokType::LPAREN) {
                        cmd.query_name = first;
                        lexer_.consume();
                        std::string inner = lexer_.expect(TokType::IDENT).text;
                        if (low2 == "spellout") {
                            lexer_.expect(TokType::COMMA);
                            std::string attr = lexer_.expect(TokType::IDENT).text;
                            lexer_.expect(TokType::RPAREN);
                            cmd.fields.push_back("spellout(" + inner + "," + attr + ")");
                        } else {
                            if (lexer_.peek().type == TokType::DOT) {
                                lexer_.consume();
                                inner += "." + lexer_.expect(TokType::IDENT).text;
                            }
                            lexer_.expect(TokType::RPAREN);
                            cmd.fields.push_back(low2 + "(" + inner + ")");
                        }
                        parse_field_tail();
                        return cmd;
                    }
                }
                cmd.fields.push_back(first);
                cmd.fields.push_back(second);
                parse_field_tail();
                return cmd;
            }
            cmd.fields.push_back(first);
            parse_field_tail();
            return cmd;
        }

        parse_field_tail();
        return cmd;
    }
    else if (kw == "set") {
        cmd.type = CommandType::SET;
        // Syntax: set <name> <value>
        // value can be a number, ident, or comma-separated list
        Token name_tok = lexer_.next();
        cmd.set_name = name_tok.text;
        // Collect the rest as value: concatenate tokens separated by commas/spaces
        std::string val;
        while (lexer_.peek().type != TokType::END && lexer_.peek().type != TokType::SEMI) {
            if (lexer_.peek().type == TokType::COMMA) {
                lexer_.consume();
                if (!val.empty()) val += ",";
                continue;
            }
            Token vt = lexer_.next();
            if (!val.empty() && val.back() != ',') val += " ";
            val += vt.text;
        }
        cmd.set_value = val;
        return cmd;
    }
    else if (kw == "drop") {
        cmd.type = CommandType::DROP;
        Token what = lexer_.next();
        cmd.query_name = what.text;  // "all" or a named query name
        return cmd;
    }
    else if (kw == "show") {
        Token what = lexer_.next();
        if (what.text == "attributes" || what.text == "attrs") cmd.type = CommandType::SHOW_ATTRS;
        else if (what.text == "settings") {
            cmd.type = CommandType::SHOW_SETTINGS;
        }
        else if (what.text == "regions") {
            cmd.type = CommandType::SHOW_REGIONS;
            // Optional type name: "show regions text" → list all regions of type "text"
            if (lexer_.peek().type == TokType::IDENT) {
                cmd.query_name = lexer_.next().text;
            }
        }
        else if (what.text == "named") cmd.type = CommandType::SHOW_NAMED;
        else if (what.text == "info") cmd.type = CommandType::SHOW_INFO;
        else if (what.text == "values") {
            cmd.type = CommandType::SHOW_VALUES;
            // Required attribute name: "show values upos" or "show values text_genre"
            Token attr_tok = lexer_.next();
            cmd.query_name = attr_tok.text;
        }
        else throw std::runtime_error("Unknown show target: " + what.text);
        return cmd;
    }
    else throw std::runtime_error("Unknown command: " + kw);

    // coll: optional (QueryName) / (on hubLabel) before optional bare QueryName
    if (cmd.type == CommandType::COLL) {
        while (lexer_.peek().type == TokType::LPAREN) {
            lexer_.consume();
            if (lexer_.peek().type != TokType::IDENT)
                throw std::runtime_error("coll: expected query name or `on` after `(`");
            std::string open = lexer_.peek().text;
            std::string open_low = open;
            std::transform(open_low.begin(), open_low.end(), open_low.begin(), ::tolower);
            if (open_low == "on") {
                lexer_.consume();
                std::string lab = lexer_.expect(TokType::IDENT).text;
                if (!cmd.coll_on_label.empty())
                    throw std::runtime_error("coll: duplicate `(on <label>)`");
                cmd.coll_on_label = std::move(lab);
            } else {
                std::string qn = lexer_.next().text;
                if (!cmd.query_name.empty())
                    throw std::runtime_error("coll: duplicate parenthesized match-set name");
                cmd.query_name = std::move(qn);
            }
            lexer_.expect(TokType::RPAREN);
        }
    }

    // Optional query target(s). For `freq`, allow comma-separated names: freq Q1, Q2 by field
    if (cmd.type == CommandType::FREQ && lexer_.peek().type == TokType::IDENT
        && lexer_.peek().text != "by" && lexer_.peek().text != "vs") {
        cmd.freq_query_names.push_back(lexer_.next().text);
        while (lexer_.peek().type == TokType::COMMA) {
            lexer_.consume();
            cmd.freq_query_names.push_back(lexer_.expect(TokType::IDENT).text);
        }
        // one name: the set to count, as for `count Q by` (else `freq Q by` counted the last query)
        if (cmd.freq_query_names.size() == 1) cmd.query_name = cmd.freq_query_names[0];
    } else if (cmd.type != CommandType::STATS
               && lexer_.peek().type == TokType::IDENT && lexer_.peek().text != "by"
               && lexer_.peek().text != "vs"
               && !(cmd.type == CommandType::COLL && !cmd.query_name.empty())) {
        if (cmd.type == CommandType::COLL) {
            // `coll on b by …` — `on` starts the hub clause, not a named match set
            std::string plow = lexer_.peek().text;
            std::transform(plow.begin(), plow.end(), plow.begin(), ::tolower);
            if (plow != "on")
                cmd.query_name = lexer_.next().text;
        } else {
            cmd.query_name = lexer_.next().text;
        }
    }

    // cat: optional CQP window after the set name: `cat A 0 19` (hits 0 to 19), `cat A 20` (a page from 20)
    if (cmd.type == CommandType::CAT && lexer_.peek().type == TokType::NUMBER) {
        cmd.cat_from = std::stoull(lexer_.next().text);
        if (lexer_.peek().type == TokType::NUMBER) {
            cmd.cat_to = std::stoull(lexer_.next().text);
            if (cmd.cat_to < cmd.cat_from)
                throw std::runtime_error("cat: the window ends before it starts (cat " + std::to_string(cmd.cat_from)
                                         + " " + std::to_string(cmd.cat_to) + ")");
        }
    }

    // coll: optional unparenthesized `on <label>` after optional query name (same meaning as `(on label)`)
    if (cmd.type == CommandType::COLL && lexer_.peek().type == TokType::IDENT) {
        std::string plow = lexer_.peek().text;
        std::transform(plow.begin(), plow.end(), plow.begin(), ::tolower);
        if (plow == "on") {
            lexer_.consume();
            std::string lab = lexer_.expect(TokType::IDENT).text;
            if (!cmd.coll_on_label.empty())
                throw std::runtime_error("coll: duplicate hub label (`on` / parentheses)");
            cmd.coll_on_label = std::move(lab);
        }
    }

    // `count Q1, Q2 by ...` leaves a comma after the first name; `by` is never parsed (fields empty).
    // Multi-query aggregation is only implemented for `freq Q1, Q2 by ...`.
    if ((cmd.type == CommandType::COUNT || cmd.type == CommandType::GROUP
         || cmd.type == CommandType::SORT)
        && lexer_.peek().type == TokType::COMMA) {
        throw std::runtime_error(
            "multi-query count/group/sort is not supported; use `freq Q1, Q2 by <fields>` to "
            "compare named queries, or run one command per query (e.g. `count Q1 by ...`).");
    }

    // keyness: optional "vs RefName"
    if (cmd.type == CommandType::KEYNESS &&
        lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "vs") {
        lexer_.consume();  // eat "vs"
        cmd.ref_query_name = lexer_.expect(TokType::IDENT).text;
    }

    auto parse_field_expr = [&]() -> std::string {
        Token ft = lexer_.next();
        std::string field = ft.text;
        std::string low = field;
        std::transform(low.begin(), low.end(), low.begin(), ::tolower);
        if (is_geo_field_function(low) && lexer_.peek().type == TokType::LPAREN)
            return read_geo_field_call(lexer_, low);
        if ((low == "tcnt" || low == "gaps" || low == "forms" || low == "spellout"
             || date_part_of_function(low)
             || low == "strlen")
            && lexer_.peek().type == TokType::LPAREN) {
            lexer_.consume();
            std::string inner = lexer_.expect(TokType::IDENT).text;
            if (low == "spellout") {
                lexer_.expect(TokType::COMMA);
                std::string attr = lexer_.expect(TokType::IDENT).text;
                lexer_.expect(TokType::RPAREN);
                return "spellout(" + inner + "," + attr + ")";
            }
            if (lexer_.peek().type == TokType::DOT) {
                lexer_.consume();
                inner += "." + lexer_.expect(TokType::IDENT).text;
            }
            lexer_.expect(TokType::RPAREN);
            return low + "(" + inner + ")";
        }
        if (lexer_.peek().type == TokType::DOT) {
            lexer_.consume();
            field += "." + lexer_.expect(TokType::IDENT).text;
        }
        return field;
    };

    if (cmd.type == CommandType::STATS) {
        auto parse_metric = [&]() -> GroupCommand::StatMetric {
            GroupCommand::StatMetric metric;
            Token mt = lexer_.expect(TokType::IDENT);
            std::string mk = mt.text;
            std::transform(mk.begin(), mk.end(), mk.begin(), ::tolower);
            if (mk == "avg") metric.kind = GroupCommand::StatMetric::Kind::AVG;
            else if (mk == "median") metric.kind = GroupCommand::StatMetric::Kind::MEDIAN;
            else throw std::runtime_error("stats supports only avg(...) and median(...)");
            lexer_.expect(TokType::LPAREN);
            metric.expr = parse_field_expr();
            lexer_.expect(TokType::RPAREN);
            return metric;
        };

        cmd.stats_metrics.push_back(parse_metric());
        while (lexer_.peek().type == TokType::COMMA) {
            lexer_.consume();
            cmd.stats_metrics.push_back(parse_metric());
        }
        if (cmd.stats_metrics.empty())
            throw std::runtime_error("stats requires at least one metric");
        if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "by") {
            lexer_.consume();
            cmd.fields.push_back(parse_field_expr());
            while (lexer_.peek().type == TokType::COMMA) {
                lexer_.consume();
                cmd.fields.push_back(parse_field_expr());
            }
        }
        return cmd;
    }

    // sort: CQP options after a field — `%c` / `%d` (case / diacritic insensitive) and
    // boundaries `on match[-1]..match[-5]`; kept in the field's text (query/sort_field.h)
    auto parse_sort_anchor = [&]() -> std::string {
        std::string a = lexer_.expect(TokType::IDENT).text;
        if (lexer_.peek().type == TokType::LBRACKET) {
            lexer_.consume();
            a += "[" + lexer_.expect(TokType::NUMBER).text + "]";
            lexer_.expect(TokType::RBRACKET);
        }
        return a;
    };
    auto parse_by_field = [&]() -> std::string {
        std::string field = parse_field_expr();
        // the options also for count / group / freq (a context position's frequency: KonText)
        if (cmd.type != CommandType::SORT && cmd.type != CommandType::COUNT && cmd.type != CommandType::GROUP
            && cmd.type != CommandType::FREQ)
            return field;
        if (lexer_.peek().type == TokType::PERCENT) {
            lexer_.consume();
            const std::string flags = lexer_.expect(TokType::IDENT).text;
            for (char f : flags)
                if (f != 'c' && f != 'd' && f != 'r')
                    throw std::runtime_error(kw + ": unsupported flag %" + std::string(1, f) + " (use %c, %d, %r)");
            field += " %" + flags;
        }
        if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "on") {
            lexer_.consume();
            const std::string from = parse_sort_anchor();
            std::string to = from;
            if (lexer_.peek().type == TokType::DOT) {
                lexer_.consume();
                lexer_.expect(TokType::DOT);
                to = parse_sort_anchor();
            }
            field += " on " + from + ".." + to;
        }
        return field;
    };

    // "by" field_list
    if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "by") {
        lexer_.consume();
        cmd.fields.push_back(parse_by_field());

        while (lexer_.peek().type == TokType::COMMA) {
            lexer_.consume();
            cmd.fields.push_back(parse_by_field());
        }
    }

    return cmd;
}

TokenQuery Parser::parse_token_query() {
    TokenQuery tq;
    tq.tokens.push_back(parse_token_expr());

    QueryRelation rel;
    while (try_parse_relation(rel)) {
        tq.relations.push_back(rel);
        tq.tokens.push_back(parse_token_expr());
        // A dependency operator relates two single tokens: next to a repeated token
        // ([A] [B]* > [C]) it is unclear which token it is about, and with zero
        // repetitions it would silently relate the neighbouring tokens instead
        if (rel.type != RelationType::SEQUENCE) {
            const QueryToken& l = tq.tokens[tq.tokens.size() - 2];
            const QueryToken& r = tq.tokens.back();
            if (l.has_repetition() || r.has_repetition())
                throw std::runtime_error(
                    "A dependency relation (<, >, <<, >>) cannot involve a repeated token (*, +, ?, {n,m}): "
                    "it would be unclear which token it relates (and with zero repetitions it would relate "
                    "the neighbouring token instead). Relate single tokens, or use a restriction inside a "
                    "token, e.g. [upos=\"NOUN\" & child [upos=\"DET\"]]");
        }
    }
    reject_chain_through_excluded_token(tq);

    // Structural clauses: within, not within, containing, not containing
    // These can be chained: "within s containing np not containing subtree [upos='VERB']"
    while (lexer_.peek().type == TokType::IDENT) {
        const std::string& kw = lexer_.peek().text;
        if (kw == "within") {
            lexer_.consume();
            parse_within_clause(tq);
        } else if (kw == "not") {
            // Look ahead: "not within" or "not containing"
            Token not_tok = lexer_.next();
            Token next = lexer_.peek();
            if (next.type == TokType::IDENT && next.text == "within") {
                lexer_.consume();
                parse_within_clause(tq, /*negated=*/true);
            } else if (next.type == TokType::IDENT && next.text == "containing") {
                lexer_.consume();
                parse_containing_clause(tq, /*negated=*/true);
            } else {
                throw std::runtime_error("Expected 'within' or 'containing' after 'not' at position " +
                                         std::to_string(not_tok.pos));
            }
        } else if (kw == "containing") {
            lexer_.consume();
            parse_containing_clause(tq, /*negated=*/false);
        } else {
            break;
        }
    }

    // #12: Global filters :: [match.region_attr op value | a.attr = b.attr] [& ...]*
    if (lexer_.peek().type == TokType::DCOLON) {
        lexer_.consume();
        parse_global_filters(tq);
    }

    return tq;
}

QueryToken Parser::parse_token_expr() {
    QueryToken qt;

    // `dep_subtree(src)` without a leading label (e.g. `Q = dep_subtree(head)`).
    Token t_dep = lexer_.peek();
    if (t_dep.type == TokType::IDENT && t_dep.text == "dep_subtree") {
        lexer_.consume();
        lexer_.expect(TokType::LPAREN);
        std::string src = lexer_.expect(TokType::IDENT).text;
        lexer_.expect(TokType::RPAREN);
        qt.is_dep_subtree = true;
        qt.dep_subtree_source = std::move(src);
        parse_repetition(qt);
        return qt;
    }

    // Optional label: IDENT ":"
    Token t = lexer_.peek();
    if (t.type == TokType::IDENT) {
        // Look ahead for ":"
        Token t1 = lexer_.next();
        if (lexer_.peek().type == TokType::COLON) {
            lexer_.consume();
            qt.name = t1.text;
        } else {
            // Not a label — error or bare ident
            throw std::runtime_error("Expected ':' or '[' after identifier '" +
                                     t1.text + "' at position " + std::to_string(t1.pos));
        }
    }

    if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "dep_subtree") {
        lexer_.consume();
        lexer_.expect(TokType::LPAREN);
        std::string src = lexer_.expect(TokType::IDENT).text;
        lexer_.expect(TokType::RPAREN);
        qt.is_dep_subtree = true;
        qt.dep_subtree_source = std::move(src);
        parse_repetition(qt);
        return qt;
    }

    // Region boundary anchors: <s>, </s>, <text genre="book"> etc.
    if (lexer_.peek().type == TokType::REGION_START) {
        Token rs = lexer_.next();
        qt.anchor = RegionAnchorType::REGION_START;
        qt.conditions = nullptr;

        // Parse token text: "s" or "text genre=\"book\" id=\"doc42\""
        // Extract region name (first word) and optional key="value" pairs
        const std::string& content = rs.text;
        size_t i = 0;
        // Region name
        while (i < content.size() && !std::isspace(static_cast<unsigned char>(content[i]))) ++i;
        qt.anchor_region = content.substr(0, i);

        auto try_parse_clause = [&](size_t& pos, AnchorRegionClause* out) -> bool {
            while (pos < content.size() && std::isspace(static_cast<unsigned char>(content[pos]))) ++pos;
            if (pos >= content.size()) return false;
            static const struct {
                const char* pref;
                size_t len;
                AnchorRegionClauseKind kind;
            } kClauses[] = {
                {"contains(", 9, AnchorRegionClauseKind::Contains},
                {"rcontains(", 10, AnchorRegionClauseKind::RcontainsOf},
                {"rchild(", 7, AnchorRegionClauseKind::RchildOf},
            };
            for (const auto& c : kClauses) {
                if (pos + c.len > content.size() || content.compare(pos, c.len, c.pref, c.len) != 0)
                    continue;
                pos += c.len;
                size_t id0 = pos;
                while (pos < content.size()
                       && (std::isalnum(static_cast<unsigned char>(content[pos]))
                           || content[pos] == '_'))
                    ++pos;
                if (pos == id0)
                    throw std::runtime_error(std::string(c.pref) + " in region anchor requires a label");
                out->peer_label = content.substr(id0, pos - id0);
                out->kind = c.kind;
                if (pos >= content.size() || content[pos] != ')')
                    throw std::runtime_error(std::string(c.pref) + " in region anchor expected ')'");
                ++pos;
                return true;
            }
            return false;
        };

        // Interleaved: key=value attrs and rchild(...)/rcontains(...)/contains(...) (not "child")
        while (true) {
            while (i < content.size() && std::isspace(static_cast<unsigned char>(content[i]))) ++i;
            if (i >= content.size()) break;
            AnchorRegionClause cl;
            if (try_parse_clause(i, &cl)) {
                qt.anchor_region_clauses.push_back(std::move(cl));
                continue;
            }
            size_t key_start = i;
            while (i < content.size() && content[i] != '=' && !std::isspace(static_cast<unsigned char>(content[i])))
                ++i;
            std::string key = content.substr(key_start, i - key_start);
            if (key.empty())
                throw std::runtime_error("Malformed region anchor after '" + qt.anchor_region + "'");
            while (i < content.size() && std::isspace(static_cast<unsigned char>(content[i]))) ++i;
            // `key in ("a", "b")`: alternatives
            if (i + 1 < content.size() && content[i] == 'i' && content[i + 1] == 'n'
                && (i + 2 >= content.size() || content[i + 2] == '(' || std::isspace(static_cast<unsigned char>(content[i + 2])))) {
                i += 2;
                while (i < content.size() && std::isspace(static_cast<unsigned char>(content[i]))) ++i;
                if (i >= content.size() || content[i] != '(')
                    throw std::runtime_error("Expected '(' after 'in' in region anchor attribute " + key);
                ++i;
                std::string alts;
                while (true) {
                    while (i < content.size() && (std::isspace(static_cast<unsigned char>(content[i])) || content[i] == ',')) ++i;
                    if (i >= content.size())
                        throw std::runtime_error("Expected ')' closing the list of region anchor attribute " + key);
                    if (content[i] == ')') { ++i; break; }
                    if (content[i] != '"')
                        throw std::runtime_error("Expected a \"quoted\" value in the list of region anchor attribute " + key);
                    ++i;
                    std::string one;
                    while (i < content.size() && content[i] != '"') one += content[i++];
                    if (i < content.size()) ++i;
                    if (!alts.empty()) alts += kAnchorValueSep;
                    alts += one;
                }
                qt.anchor_attrs.emplace_back(std::move(key), std::move(alts));
                continue;
            }
            if (i >= content.size() || content[i] != '=')
                throw std::runtime_error("Expected '=' in region anchor attribute or rchild/contains(...)");
            ++i;
            while (i < content.size() && std::isspace(static_cast<unsigned char>(content[i]))) ++i;
            std::string value;
            if (i < content.size() && content[i] == '"') {
                ++i;
                while (i < content.size() && content[i] != '"') value += content[i++];
                if (i < content.size()) ++i;
                // `"a"|"b"`: alternatives
                while (true) {
                    size_t k = i;
                    while (k < content.size() && std::isspace(static_cast<unsigned char>(content[k]))) ++k;
                    if (k + 1 >= content.size() || content[k] != '|') break;
                    ++k;
                    while (k < content.size() && std::isspace(static_cast<unsigned char>(content[k]))) ++k;
                    if (k >= content.size() || content[k] != '"') break;
                    ++k;
                    value += kAnchorValueSep;
                    while (k < content.size() && content[k] != '"') value += content[k++];
                    i = k < content.size() ? k + 1 : k;
                }
            } else {
                size_t val_start = i;
                while (i < content.size() && !std::isspace(static_cast<unsigned char>(content[i]))) ++i;
                value = content.substr(val_start, i - val_start);
            }
            qt.anchor_attrs.emplace_back(std::move(key), std::move(value));
        }

        // `<err code="SPLIT"> where MM, NN` — discontinuous-aware filter on
        // a previously bound match set. AND semantics across refs. Resolved
        // by the CLI driver before execute().
        if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "where") {
            lexer_.consume();
            while (true) {
                Token ref = lexer_.expect(TokType::IDENT);
                qt.where_refs.push_back(ref.text);
                if (lexer_.peek().type == TokType::COMMA) {
                    lexer_.consume();
                    continue;
                }
                break;
            }
        }

        return qt;
    }
    if (lexer_.peek().type == TokType::REGION_END) {
        Token re = lexer_.next();
        qt.anchor = RegionAnchorType::REGION_END;
        qt.anchor_region = re.text;
        qt.conditions = nullptr;
        return qt;
    }

    // Token expression: "[" conditions "]" or "string"
    t = lexer_.peek();
    if (t.type == TokType::LBRACKET) {
        lexer_.consume();
        if (lexer_.peek().type != TokType::RBRACKET) {
            qt.conditions = parse_conditions();
        }
        lexer_.expect(TokType::RBRACKET);
    } else if (t.type == TokType::STRING) {
        // "aux" → [form="aux" | contr_form="aux"]+
        // + matches maximal contiguous runs (one hit per run); see executor single-token path.
        lexer_.consume();
        std::string raw = t.text;
        AttrCondition ac;
        ac.attr = "form";
        interpret_quoted_eq_string(ac, raw, opts_.strict_quoted_strings, &t.raw);
        auto form_node = ConditionNode::make_leaf(std::move(ac));
        AttrCondition ac_contr;
        ac_contr.attr = "contr_form";
        interpret_quoted_eq_string(ac_contr, std::move(raw), opts_.strict_quoted_strings, &t.raw);
        auto contr_node = ConditionNode::make_leaf(std::move(ac_contr));
        qt.conditions = ConditionNode::make_branch(BoolOp::OR, std::move(form_node), std::move(contr_node));
        qt.min_repeat = 1;
        qt.max_repeat = REPEAT_UNBOUNDED;
        qt.bare_string = true;
    } else if (t.type == TokType::REGEX) {
        // /pattern/ → [form=/pattern/ | contr_form=/pattern/]+
        lexer_.consume();
        AttrCondition ac;
        ac.attr = "form";
        ac.op = CompOp::REGEX;
        ac.value = t.text;
        auto form_node = ConditionNode::make_leaf(std::move(ac));
        AttrCondition ac_contr;
        ac_contr.attr = "contr_form";
        ac_contr.op = CompOp::REGEX;
        ac_contr.value = t.text;
        auto contr_node = ConditionNode::make_leaf(std::move(ac_contr));
        qt.conditions = ConditionNode::make_branch(BoolOp::OR, std::move(form_node), std::move(contr_node));
        qt.min_repeat = 1;
        qt.max_repeat = REPEAT_UNBOUNDED;
        qt.bare_string = true;
    } else if (t.type == TokType::LPAREN) {
        // CQP / Manatee groups: `( A B )+`, `( A B ){1,2}`, `( A | B C )`
        throw std::runtime_error("Unexpected '(' at position " + std::to_string(t.pos) + " (" + groups_message() + ")");
    } else {
        throw std::runtime_error("Expected '[' or string or /regex/ at position " +
                                 std::to_string(t.pos));
    }

    // Optional repetition quantifier: {n,m}, {n,}, {n}, +, ?
    const size_t before_rep = lexer_.peek().pos;
    parse_repetition(qt);
    if (qt.bare_string && lexer_.peek().pos != before_rep) qt.bare_repeat_given = true;

    return qt;
}

// Relation keywords inside a token: dependency (child, parent, sibling, descendant, ancestor)
// and order (next, prev, after, before). false for any other word.
static bool relation_keyword(const std::string& lower, StructRelType& srt) {
    if (lower == "child") srt = StructRelType::CHILD;
    else if (lower == "parent") srt = StructRelType::PARENT;
    else if (lower == "sibling") srt = StructRelType::SIBLING;
    else if (lower == "descendant") srt = StructRelType::DESCENDANT;
    else if (lower == "ancestor") srt = StructRelType::ANCESTOR;
    else if (lower == "next") srt = StructRelType::NEXT;
    else if (lower == "prev") srt = StructRelType::PREV;
    else if (lower == "after") srt = StructRelType::AFTER;
    else if (lower == "before") srt = StructRelType::BEFORE;
    else return false;
    return true;
}

static bool is_order_relation(StructRelType srt) {
    return srt == StructRelType::NEXT || srt == StructRelType::PREV || srt == StructRelType::AFTER ||
           srt == StructRelType::BEFORE;
}

void Parser::parse_repetition(QueryToken& qt) {
    Token t = lexer_.peek();

    if (t.type == TokType::PLUS) {
        lexer_.consume();
        qt.min_repeat = 1;
        qt.max_repeat = REPEAT_UNBOUNDED;
        return;
    }
    if (t.type == TokType::STAR) {
        lexer_.consume();
        qt.min_repeat = 0;
        qt.max_repeat = REPEAT_UNBOUNDED;
        return;
    }
    if (t.type == TokType::QUESTION) {
        lexer_.consume();
        qt.min_repeat = 0;
        qt.max_repeat = 1;
        return;
    }
    if (t.type != TokType::LBRACE) return;

    lexer_.consume();  // consume {

    Token n1 = lexer_.expect(TokType::NUMBER);
    int min_val = std::stoi(n1.text);
    if (min_val < 0)
        throw std::runtime_error("Repetition minimum must be >= 0 at position " +
                                 std::to_string(n1.pos));

    if (lexer_.peek().type == TokType::RBRACE) {
        // {n} — exact count
        lexer_.consume();
        qt.min_repeat = min_val;
        qt.max_repeat = min_val;
        return;
    }

    lexer_.expect(TokType::COMMA);

    if (lexer_.peek().type == TokType::RBRACE) {
        // {n,} — n or more
        lexer_.consume();
        qt.min_repeat = min_val;
        qt.max_repeat = REPEAT_UNBOUNDED;
        return;
    }

    Token n2 = lexer_.expect(TokType::NUMBER);
    int max_val = std::stoi(n2.text);
    if (max_val < min_val)
        throw std::runtime_error("Repetition maximum (" + std::to_string(max_val) +
                                 ") must be >= minimum (" + std::to_string(min_val) +
                                 ") at position " + std::to_string(n2.pos));
    lexer_.expect(TokType::RBRACE);

    qt.min_repeat = min_val;
    qt.max_repeat = max_val;
}

ConditionPtr Parser::parse_conditions() {
    return parse_or_condition();
}

ConditionPtr Parser::parse_or_condition() {
    auto left = parse_and_condition();
    while (lexer_.peek().type == TokType::PIPE) {
        lexer_.consume();
        auto right = parse_and_condition();
        left = ConditionNode::make_branch(BoolOp::OR, left, right);
    }
    return left;
}

ConditionPtr Parser::parse_and_condition() {
    auto left = parse_primary_condition();
    while (lexer_.peek().type == TokType::AMP) {
        lexer_.consume();
        auto right = parse_primary_condition();
        left = ConditionNode::make_branch(BoolOp::AND, left, right);
    }
    return left;
}

ConditionPtr Parser::parse_primary_condition() {
    // Negation: ![…] / !(… | …)
    if (lexer_.peek().type == TokType::BANG) {
        lexer_.consume();
        return negate_condition(parse_primary_condition());
    }
    // Parenthesized group
    if (lexer_.peek().type == TokType::LPAREN) {
        lexer_.consume();
        auto cond = parse_conditions();
        lexer_.expect(TokType::RPAREN);
        return cond;
    }

    // Count condition: count(child[upos="ADJ"]) >= 3
    if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "count") {
        Token count_tok = lexer_.next();  // consume "count"
        if (lexer_.peek().type == TokType::LPAREN) {
            lexer_.consume();  // consume (

            // Parse relation keyword
            Token rel_tok = lexer_.expect(TokType::IDENT);
            std::string rel_lower = rel_tok.text;
            std::transform(rel_lower.begin(), rel_lower.end(), rel_lower.begin(), ::tolower);
            StructRelType srt;
            if (!relation_keyword(rel_lower, srt))
                throw std::runtime_error("Expected relation keyword (child/parent/sibling/descendant/ancestor/next/prev/after/before) in count() at position " + std::to_string(rel_tok.pos));

            // Optional filter: [conditions]
            ConditionPtr filter;
            if (lexer_.peek().type == TokType::LBRACKET) {
                lexer_.consume();
                if (lexer_.peek().type != TokType::RBRACKET)
                    filter = parse_conditions();
                lexer_.expect(TokType::RBRACKET);
            }

            lexer_.expect(TokType::RPAREN);  // closing )

            // Comparison operator
            CompOp op;
            Token op_tok = lexer_.next();
            switch (op_tok.type) {
                case TokType::EQ:   op = CompOp::EQ;  break;
                case TokType::NEQ:  op = CompOp::NEQ; break;
                case TokType::LT:   op = CompOp::LT;  break;
                case TokType::GT:   op = CompOp::GT;  break;
                case TokType::LTE:  op = CompOp::LTE; break;
                case TokType::GTE:  op = CompOp::GTE; break;
                default: throw std::runtime_error("Expected comparison operator after count() at position " + std::to_string(op_tok.pos));
            }

            int64_t value = std::stoll(lexer_.expect(TokType::NUMBER).text);
            return ConditionNode::make_count(srt, filter, op, value);
        }
        // count not followed by ( — not a count expression
        throw std::runtime_error("Expected '(' after 'count' at position " + std::to_string(count_tok.pos));
    }

    // Check for [not] structural relation keyword
    if (lexer_.peek().type == TokType::IDENT) {
        std::string lower = lexer_.peek().text;
        std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);

        // Check for "not child [...]" etc.
        bool negated = false;
        if (lower == "not") {
            // Peek further: if next is a structural keyword, this is negated structural
            Token not_tok = lexer_.next();  // consume "not"
            if (lexer_.peek().type == TokType::IDENT) {
                std::string next_lower = lexer_.peek().text;
                std::transform(next_lower.begin(), next_lower.end(), next_lower.begin(), ::tolower);
                StructRelType probe;
                if (relation_keyword(next_lower, probe)) {
                    negated = true;
                    lower = next_lower;
                } else {
                    // Not a structural keyword after "not" — error, "not" isn't a valid attr name
                    throw std::runtime_error("Expected relation keyword (child/parent/sibling/descendant/ancestor/next/prev/after/before) after 'not' at position " + std::to_string(not_tok.pos));
                }
            } else {
                throw std::runtime_error("Expected structural keyword after 'not' at position " + std::to_string(not_tok.pos));
            }
        }

        StructRelType srt;
        bool is_struct = relation_keyword(lower, srt);
        // next / prev / after / before are relations only before `[` or `name:[`, so an
        // attribute of that name (`after="x"`) is still read as an attribute
        if (is_struct && !negated && is_order_relation(srt)) {
            Lexer ahead = lexer_;
            ahead.next();
            const TokType t2 = ahead.peek().type;
            if (t2 != TokType::LBRACKET) {
                bool named = false;
                if (t2 == TokType::IDENT) {
                    ahead.next();
                    named = ahead.peek().type == TokType::COLON;
                }
                if (!named) is_struct = false;
            }
        }

        if (is_struct) {
            lexer_.consume();  // consume the keyword

            // Optional name: child b:[...]
            std::string nested_name;
            if (lexer_.peek().type == TokType::IDENT) {
                // Could be name:[] - check for colon
                Token name_tok = lexer_.next();
                if (lexer_.peek().type == TokType::COLON) {
                    lexer_.consume();
                    nested_name = name_tok.text;
                    if (negated) {
                        throw std::runtime_error(
                            "you cannot name tokens in a negative scope");
                    }
                } else {
                    // Not a name, error - we expected [ after keyword
                    throw std::runtime_error("Expected '[' or name:[] after structural keyword at position " + std::to_string(name_tok.pos));
                }
            }

            lexer_.expect(TokType::LBRACKET);
            ConditionPtr nested;
            if (lexer_.peek().type != TokType::RBRACKET) {
                nested = parse_conditions();
            }
            lexer_.expect(TokType::RBRACKET);
            return ConditionNode::make_structural(srt, nested, nested_name, negated);
        }
    }

    // nvals(attr) op NUMBER — multivalue cardinality (pipe-separated components)
    if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "nvals") {
        lexer_.consume();
        lexer_.expect(TokType::LPAREN);
        AttrCondition ac;
        ac.is_nvals = true;
        Token t = lexer_.expect(TokType::IDENT);
        ac.attr = t.text;
        if (lexer_.peek().type == TokType::DOT) {
            lexer_.consume();
            ac.attr += "." + lexer_.expect(TokType::IDENT).text;
        }
        reject_ud_feats_dot_syntax(ac.attr, t.pos);
        lexer_.expect(TokType::RPAREN);
        Token op_tok = lexer_.next();
        switch (op_tok.type) {
            case TokType::EQ:  ac.op = CompOp::EQ;  break;
            case TokType::NEQ: ac.op = CompOp::NEQ; break;
            case TokType::LT:  ac.op = CompOp::LT;  break;
            case TokType::GT:  ac.op = CompOp::GT;  break;
            case TokType::LTE: ac.op = CompOp::LTE; break;
            case TokType::GTE: ac.op = CompOp::GTE; break;
            default:
                throw std::runtime_error("Expected comparison operator after nvals(...) at position " +
                                         std::to_string(op_tok.pos));
        }
        ac.nvals_compare = std::stoll(lexer_.expect(TokType::NUMBER).text);
        return ConditionNode::make_leaf(std::move(ac));
    }

    // attr op value
    AttrCondition ac;

    // Attribute name: ident, optionally "a.b", or a single ident "feats/Number" (slash form)
    Token t = lexer_.expect(TokType::IDENT);
    ac.attr = t.text;
    if (lexer_.peek().type == TokType::DOT) {
        lexer_.consume();
        const std::string field = lexer_.expect(TokType::IDENT).text;
        // `_` is the token itself (CQP's "this" label): `[_.text_genre="x"]` = `[text_genre="x"]`
        ac.attr = ac.attr == "_" ? field : ac.attr + "." + field;
    }
    reject_ud_feats_dot_syntax(ac.attr, t.pos);

    // Operator
    Token op = lexer_.next();
    switch (op.type) {
        case TokType::EQ: {
            // Check for regex: = /pattern/
            Token val = lexer_.peek();
            if (val.type == TokType::REGEX) {
                lexer_.consume();
                ac.op = CompOp::REGEX;
                ac.value = val.text;
            } else {
                Token v = lexer_.next();
                if (v.type == TokType::STRING) {
                    interpret_quoted_eq_string(ac, std::string(v.text), opts_.strict_quoted_strings, &v.raw);
                } else if (v.type == TokType::NUMBER) {
                    ac.op = CompOp::EQ;
                    ac.value = v.text;
                } else {
                    throw std::runtime_error("Expected string or number after '=' at position " +
                                             std::to_string(v.pos));
                }
            }
            break;
        }
        case TokType::NEQ: {
            Token v = lexer_.next();
            if (v.type == TokType::STRING) {
                interpret_quoted_neq_string(ac, std::string(v.text), opts_.strict_quoted_strings, &v.raw);
            } else {
                ac.op = CompOp::NEQ;
                ac.value = v.text;
                // `!= /pattern/`: the complement of `= /pattern/` (same matching rules)
                if (v.type == TokType::REGEX) ac.neq_regex = true;
            }
            break;
        }
        case TokType::LT:   ac.op = CompOp::LT;   ac.value = lexer_.next().text; break;
        case TokType::GT:   ac.op = CompOp::GT;    ac.value = lexer_.next().text; break;
        case TokType::LTE:  ac.op = CompOp::LTE;   ac.value = lexer_.next().text; break;
        case TokType::GTE:  ac.op = CompOp::GTE;   ac.value = lexer_.next().text; break;
        default:
            throw std::runtime_error("Expected comparison operator at position " +
                                     std::to_string(op.pos));
    }

    // Optional %c (case-insensitive), %d (diacritics-insensitive) flags
    while (lexer_.peek().type == TokType::PERCENT) {
        lexer_.consume();
        Token flag = lexer_.expect(TokType::IDENT);
        // %c, %d, or both in one flag (%cd, as in CQP)
        for (char f : flag.text) {
            // %c on a pattern makes it case-insensitive ((?i), as in CQP); on a literal it folds
            if (f == 'c' && (ac.op == CompOp::REGEX || ac.neq_regex)) {
                if (ac.value.rfind("(?i)", 0) != 0) ac.value = "(?i)" + ac.value;
            } else if (f == 'c') ac.case_insensitive = true;
            else if (f == 'd') ac.diacritics_insensitive = true;
            else throw std::runtime_error("Unknown flag '%" + flag.text + "' (expected %c, %d or %cd) at position " +
                                          std::to_string(flag.pos));
        }
    }

    return ConditionNode::make_leaf(std::move(ac));
}

bool Parser::try_parse_relation(QueryRelation& rel, bool in_filter) {
    rel = QueryRelation{};   // callers reuse one variable along a chain: no layer or label carried over
    Token t = lexer_.peek();
    switch (t.type) {
        case TokType::GT:      rel.type = RelationType::GOVERNS;       break;
        case TokType::LT:      rel.type = RelationType::GOVERNED_BY;   break;
        case TokType::GTGT:    rel.type = RelationType::TRANS_GOVERNS; break;
        case TokType::LTLT:    rel.type = RelationType::TRANS_GOV_BY;  break;
        case TokType::BANG_GT: rel.type = RelationType::NOT_GOVERNS;   break;
        case TokType::BANG_LT: rel.type = RelationType::NOT_GOV_BY;    break;
        case TokType::TILDE:   rel.type = RelationType::SIBLING;       break;   // the same head
        case TokType::EQ:      rel.type = RelationType::EQUIV;         break;   // =:X, layer required (below)
        case TokType::NEQ:     rel.type = RelationType::NOT_EQUIV;     break;

        case TokType::LBRACKET:
        case TokType::STRING:
        case TokType::REGION_START:
        case TokType::REGION_END:
            // Implicit SEQUENCE relation (adjacency)
            rel.type = RelationType::SEQUENCE;
            return true;   // don't consume — the token expr will consume it

        case TokType::IDENT:
            // Could be a label for next token, or structural keyword
            if (t.text == "within" || t.text == "with" || t.text == "not" || t.text == "containing") return false;
            // Check if IDENT is followed by ":" (label) — treat as sequence
            rel.type = RelationType::SEQUENCE;
            return true;

        default:
            return false;
    }

    // Consume the explicit relation operator
    lexer_.consume();
    if (rel.type == RelationType::SIBLING && lexer_.peek().type == TokType::COLON)
        throw std::runtime_error("~ (same head) is a relation of the basic tree: it takes no layer or label");
    // `>:layer` / `>:layer:label`: a relation layer (only directly after an operator, so no clash with token
    // names `a:[...]` or `::`); a label with a colon is quoted (`>:deps:"nsubj:pass"`)
    if (lexer_.peek().type == TokType::COLON) {
        lexer_.consume();
        Token layer = lexer_.expect(TokType::IDENT);
        rel.layer = layer.text;
        if (lexer_.peek().type == TokType::COLON) {
            lexer_.consume();
            Token label = lexer_.peek();
            if (label.type != TokType::IDENT && label.type != TokType::STRING)
                throw std::runtime_error("Expected a label after '" + rel.layer + ":' (a word, or quoted: \"nsubj:pass\")");
            lexer_.consume();
            rel.label = label.text;
        }
        if (!rel.label.empty() && (rel.type == RelationType::EQUIV || rel.type == RelationType::NOT_EQUIV))
            throw std::runtime_error("An equivalence layer has no labels: =:" + rel.layer);
        if (!rel.label.empty() && (rel.type == RelationType::TRANS_GOVERNS || rel.type == RelationType::TRANS_GOV_BY))
            throw std::runtime_error("A label goes with a single edge (>:" + rel.layer + ":" + rel.label + ", <:, !>:, !<:); >>:" +
                                     rel.layer + " and <<:" + rel.layer + " follow edges of any label");
    }
    if (rel.layer.empty() && !in_filter && (rel.type == RelationType::EQUIV || rel.type == RelationType::NOT_EQUIV))
        throw std::runtime_error("Between tokens, = and != name an equivalence layer: [A] =:tuid [B], [A] !=:coref [B]");
    return true;
}

void Parser::read_region_filter_value(GlobalRegionFilter& gf) {
    const Token v = lexer_.next();
    switch (v.type) {
        case TokType::REGEX:                      // /pattern/: substring match, as on tokens
            gf.value = v.text;
            gf.regex = true;
            gf.regex_full = false;
            break;
        case TokType::STRING: {                   // quoted: a pattern when it looks like one
            const std::string& pat = v.raw.empty() ? v.text : v.raw;
            if (!opts_.strict_quoted_strings && !lone_literal_metachar(v.text)
                && string_has_regex_metachar(pat)) {
                gf.value = pat;
                gf.regex = true;
                gf.regex_full = true;
            } else {
                gf.value = v.text;
            }
            break;
        }
        case TokType::NUMBER:
        case TokType::IDENT:
            gf.value = v.text;
            break;
        default:
            throw std::runtime_error("Expected a value (string, number or /pattern/) in a region filter, got '"
                                     + v.text + "' at position " + std::to_string(v.pos));
    }
    if (gf.regex && gf.op != CompOp::EQ && gf.op != CompOp::NEQ)
        throw std::runtime_error("A pattern in a region filter can only be used with = or !=");
}

void Parser::parse_within_clause(TokenQuery& tq, bool negated) {
    // a second `within` clause: parsed on its own, kept besides the first (WithinClause)
    if (!tq.within.empty()) {
        TokenQuery more;
        parse_within_clause(more, negated);
        for (auto& gf : more.global_region_filters) tq.global_region_filters.push_back(std::move(gf));
        tq.more_withins.push_back({more.within, more.not_within, more.within_having});
        return;
    }
    tq.not_within = negated;
    // Expects "within" keyword already consumed. Parses:
    //   within s
    //   within s_tuid="XXX"
    //   within s having [cond]
    //   within <s/>            (Manatee / NoSketch Engine spelling)
    std::string full_name;
    if (lexer_.peek().type == TokType::REGION_START && !lexer_.peek().text.empty()
        && lexer_.peek().text.back() == '/') {
        std::string n = lexer_.next().text;
        n.pop_back();
        while (!n.empty() && n.back() == ' ') n.pop_back();
        if (n.find_first_of(" =") != std::string::npos)
            throw std::runtime_error("within <" + n + "/>: attributes are not supported here; use within " +
                                     n.substr(0, n.find_first_of(" =")) + " and :: filters");
        full_name = n;
    } else {
        full_name = lexer_.expect(TokType::IDENT).text;
    }

    // Check if this is shorthand: within s_tuid="XXX"
    Token next = lexer_.peek();
    if (next.type == TokType::EQ || next.type == TokType::NEQ ||
        next.type == TokType::LT || next.type == TokType::GT ||
        next.type == TokType::LTE || next.type == TokType::GTE) {
        // Shorthand: decompose region_attr into structure + attr
        auto us = full_name.find('_');
        if (us == std::string::npos || us + 1 >= full_name.size())
            throw std::runtime_error("within shorthand requires region_attr format (e.g., s_tuid)");
        tq.within = full_name.substr(0, us);

        // Parse operator and value, add as global region filter
        GlobalRegionFilter gf;
        gf.region_attr = full_name;
        Token op = lexer_.next();
        switch (op.type) {
            case TokType::EQ:   gf.op = CompOp::EQ;  break;
            case TokType::NEQ:  gf.op = CompOp::NEQ; break;
            case TokType::LT:   gf.op = CompOp::LT;  break;
            case TokType::GT:   gf.op = CompOp::GT;   break;
            case TokType::LTE:  gf.op = CompOp::LTE; break;
            case TokType::GTE:  gf.op = CompOp::GTE; break;
            default: break;
        }
        read_region_filter_value(gf);
        tq.global_region_filters.push_back(std::move(gf));
    } else {
        // Regular within: store the structure name
        tq.within = full_name;
    }

    // Check for "having [cond]" — works after both plain and shorthand within
    if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "having") {
        lexer_.consume();
        lexer_.expect(TokType::LBRACKET);
        if (lexer_.peek().type != TokType::RBRACKET) {
            tq.within_having = parse_conditions();
        }
        lexer_.expect(TokType::RBRACKET);
    }
}

void Parser::parse_containing_clause(TokenQuery& tq, bool negated) {
    // "containing" keyword already consumed.  Parses:
    //   containing s                    — structural: match encloses a full region
    //   containing subtree [cond]       — dependency: match encloses full subtree of token matching cond
    //   not containing s / not containing subtree [cond]  — negated forms

    ContainingClause cc;
    cc.negated = negated;

    Token t = lexer_.peek();
    if (t.type == TokType::IDENT && t.text == "subtree") {
        lexer_.consume();
        cc.is_subtree = true;
        lexer_.expect(TokType::LBRACKET);
        if (lexer_.peek().type != TokType::RBRACKET)
            cc.subtree_cond = parse_conditions();
        lexer_.expect(TokType::RBRACKET);
    } else if (t.type == TokType::IDENT) {
        lexer_.consume();
        cc.region = t.text;
    } else if (t.type == TokType::LBRACKET || t.type == TokType::STRING || t.type == TokType::REGEX) {
        // CQP / Manatee `<s/> containing [lemma="x"]`: a token pattern
        throw std::runtime_error(
            "'containing' takes a region (`containing np`) or `subtree [ … ]`, not a token pattern. "
            "Regions that contain such a token: `s:<s> within s having [lemma=\"x\"]`; "
            "tokens in such a region: `[] within s having [lemma=\"x\"]`");
    } else {
        throw std::runtime_error("Expected region name or 'subtree' after 'containing' at position " +
                                 std::to_string(t.pos));
    }

    tq.containing_clauses.push_back(std::move(cc));
}

void Parser::parse_global_filters(TokenQuery& tq) {
    auto parse_one = [this, &tq]() {
        Token t = lexer_.next();
        if (t.type != TokType::IDENT)
            throw std::runtime_error("Expected identifier in global filter at position " + std::to_string(t.pos));

        // A derived binding: `np:dep_subtree(n)` (dev/REGION-JOINS-PLAN.md §3.3 rule 4). It is
        // not part of the token sequence; internally it is the same derived token as the
        // (undocumented) inline form `n:[…] np:dep_subtree(n)`, which consumes no position.
        if (lexer_.peek().type == TokType::COLON) {
            lexer_.consume();
            Token f = lexer_.next();
            if (f.type != TokType::IDENT || f.text != "dep_subtree")
                throw std::runtime_error("After `" + t.text + ":` in `::` a derived binding is expected, "
                                         "e.g. `" + t.text + ":dep_subtree(n)` at position " + std::to_string(f.pos));
            if (tq.tokens.empty())
                throw std::runtime_error("dep_subtree(…) needs the token query that finds its head");
            lexer_.expect(TokType::LPAREN);
            QueryToken qt;
            qt.name = t.text;
            qt.is_dep_subtree = true;
            qt.dep_subtree_source = lexer_.expect(TokType::IDENT).text;
            lexer_.expect(TokType::RPAREN);
            tq.relations.push_back(QueryRelation{RelationType::SEQUENCE});
            tq.tokens.push_back(std::move(qt));
            return;
        }

        // Function call: distance(a, b) < 5, depth(a) > depth(b), etc.
        if (lexer_.peek().type == TokType::LPAREN) {
            // Helper lambda: parse func_name(args...) into a GlobalFuncCall.
            // Assumes the name token has been consumed; LPAREN is next.
            auto parse_func_call = [&](const std::string& name) -> GlobalFuncCall {
                GlobalFuncCall fc;
                if (name == "distance")          fc.func = GlobalFunctionType::DISTANCE;
                else if (name == "distabs")      fc.func = GlobalFunctionType::DISTABS;
                else if (name == "strlen")       fc.func = GlobalFunctionType::STRLEN;
                else if (name == "f")            fc.func = GlobalFunctionType::FREQ;
                else if (name == "year")         fc.func = GlobalFunctionType::YEAR;
                else if (name == "century")      fc.func = GlobalFunctionType::CENTURY;
                else if (name == "decade")       fc.func = GlobalFunctionType::DECADE;
                else if (name == "month")        fc.func = GlobalFunctionType::MONTH;
                else if (name == "week")         fc.func = GlobalFunctionType::WEEK;
                else if (name == "day")          fc.func = GlobalFunctionType::DAY;
                else if (name == "earliest")     fc.func = GlobalFunctionType::EARLIEST;
                else if (name == "latest")       fc.func = GlobalFunctionType::LATEST;
                else if (name == "nchildren")    fc.func = GlobalFunctionType::NCHILDREN;
                else if (name == "depth")        fc.func = GlobalFunctionType::DEPTH;
                else if (name == "ndescendants") fc.func = GlobalFunctionType::NDESCENDANTS;
                else if (name == "nvals")         fc.func = GlobalFunctionType::NVALS;
                else if (name == "int")           fc.func = GlobalFunctionType::INT;
                else if (name == "contains")      fc.func = GlobalFunctionType::CONTAINS;
                else if (name == "rchild")        fc.func = GlobalFunctionType::RCHILD;
                else if (name == "rcontains")      fc.func = GlobalFunctionType::RCONTAINS;
                else if (name == "tcnt")          fc.func = GlobalFunctionType::TCNT;
                else if (name == "gaps")          fc.func = GlobalFunctionType::GAPS;
                else if (name == "lat")           fc.func = GlobalFunctionType::LAT;
                else if (name == "lon")           fc.func = GlobalFunctionType::LON;
                else if (name == "geodist")       fc.func = GlobalFunctionType::GEODIST;
                else if (name == "geocell")
                    throw std::runtime_error("geocell(...) gives a cell, not a number: use it in count by / tabulate");
                else throw std::runtime_error("Unknown function in global filter: " + name);
                lexer_.consume(); // consume LPAREN
                while (lexer_.peek().type != TokType::RPAREN) {
                    if (lexer_.peek().type == TokType::NUMBER && is_geo_function(fc.func)) {
                        fc.args.push_back(lexer_.next().text);   // geodist(x, 50.08, 14.42)
                        if (lexer_.peek().type == TokType::COMMA) lexer_.consume();
                        continue;
                    }
                    std::string arg = lexer_.expect(TokType::IDENT).text;
                    if (lexer_.peek().type == TokType::DOT) {
                        lexer_.consume();
                        arg += "." + lexer_.expect(TokType::IDENT).text;
                    }
                    fc.args.push_back(std::move(arg));
                    if (lexer_.peek().type == TokType::COMMA) lexer_.consume();
                }
                lexer_.expect(TokType::RPAREN);
                return fc;
            };

            GlobalFunctionFilter ff;
            ff.lhs = parse_func_call(t.text);

            // Read comparison operator
            Token op_tok = lexer_.next();
            switch (op_tok.type) {
                case TokType::EQ:   ff.op = CompOp::EQ;  break;
                case TokType::NEQ:  ff.op = CompOp::NEQ; break;
                case TokType::LT:   ff.op = CompOp::LT;  break;
                case TokType::GT:   ff.op = CompOp::GT;  break;
                case TokType::LTE:  ff.op = CompOp::LTE; break;
                case TokType::GTE:  ff.op = CompOp::GTE; break;
                default: throw std::runtime_error("Expected comparison after function in global filter");
            }

            // RHS: either a number or another function call
            if (lexer_.peek().type == TokType::NUMBER) {
                const std::string num = lexer_.next().text;
                ff.dbl_value = std::stod(num);
                ff.rhs_is_decimal = num.find('.') != std::string::npos;
                ff.int_value = ff.rhs_is_decimal ? static_cast<int64_t>(ff.dbl_value) : std::stoll(num);
            } else if (lexer_.peek().type == TokType::IDENT) {
                std::string rhs_name = lexer_.next().text;
                if (lexer_.peek().type != TokType::LPAREN)
                    throw std::runtime_error("Expected '(' or number after comparison in global filter");
                ff.has_rhs_func = true;
                ff.rhs = parse_func_call(rhs_name);
            } else {
                throw std::runtime_error("Expected number or function after comparison in global filter");
            }

            tq.global_function_filters.push_back(std::move(ff));
            return;
        }

        if (t.text == "match") {
            lexer_.expect(TokType::DOT);
            GlobalRegionFilter gf;
            gf.region_attr = lexer_.expect(TokType::IDENT).text;
            if (lexer_.peek().type == TokType::DOT) {
                lexer_.consume();
                gf.region_attr += "." + lexer_.expect(TokType::IDENT).text;
            }
            Token op = lexer_.next();
            switch (op.type) {
                case TokType::EQ:   gf.op = CompOp::EQ;  break;
                case TokType::NEQ:  gf.op = CompOp::NEQ; break;
                case TokType::LT:   gf.op = CompOp::LT;  break;
                case TokType::GT:   gf.op = CompOp::GT;  break;
                case TokType::LTE:  gf.op = CompOp::LTE; break;
                case TokType::GTE:  gf.op = CompOp::GTE; break;
                default: throw std::runtime_error("Expected comparison in match filter");
            }
            read_region_filter_value(gf);
            tq.global_region_filters.push_back(std::move(gf));
        } else {
            // Look ahead: "a < b" (position order), "a.attr op value" (anchored region),
            // "a.attr = b.attr" (alignment), or shorthand "text_lang = \"Dutch\"" (same as
            // match.text_lang — struct_attr must contain '_').
            Token next = lexer_.peek();
            // `:: a =:coref b`: `=` then `:` is an equivalence relation, not a comparison
            const bool eq_layer = next.type == TokType::EQ && [&] {
                Lexer ahead = lexer_;
                ahead.next();
                return ahead.peek().type == TokType::COLON;
            }();
            if ((next.type == TokType::EQ || next.type == TokType::NEQ ||
                 next.type == TokType::LT || next.type == TokType::GT ||
                 next.type == TokType::LTE || next.type == TokType::GTE)
                && t.text.find('_') != std::string::npos) {
                // Shorthand region filter on match start (implicit anchor)
                GlobalRegionFilter gf;
                gf.region_attr = t.text;
                Token op = lexer_.next();
                switch (op.type) {
                    case TokType::EQ:   gf.op = CompOp::EQ;  break;
                    case TokType::NEQ:  gf.op = CompOp::NEQ; break;
                    case TokType::LT:   gf.op = CompOp::LT;  break;
                    case TokType::GT:   gf.op = CompOp::GT;  break;
                    case TokType::LTE:  gf.op = CompOp::LTE; break;
                    case TokType::GTE:  gf.op = CompOp::GTE; break;
                    default: throw std::runtime_error("Expected comparison in global region shorthand");
                }
                read_region_filter_value(gf);
                tq.global_region_filters.push_back(std::move(gf));
            } else if (next.type == TokType::EQ && !eq_layer) {
                lexer_.consume();
                if (lexer_.peek().type == TokType::IDENT && lexer_.peek().text == "dep_subtree")
                    throw std::runtime_error("Write `" + t.text + ":dep_subtree(…)` to bind a subtree "
                                             "(`=` compares, `name:` binds)");
                throw std::runtime_error("Expected `" + t.text + ".attr`, a function or a "
                                         "struct_attr before `=` in global filter");
            } else if (next.type == TokType::LT || next.type == TokType::GT || next.type == TokType::NEQ
                       || eq_layer || next.type == TokType::BANG_GT || next.type == TokType::BANG_LT
                       || next.type == TokType::GTGT || next.type == TokType::LTLT) {
                // Positional ordering: :: a < b or :: a > b, and :: a != b (two different tokens)
                // (no '_' in first name — not struct_attr); with a layer a relation: :: a >:head b, :: a !>:deps b
                CompOp op = next.type == TokType::LT ? CompOp::LT : next.type == TokType::GT ? CompOp::GT : CompOp::NEQ;
                QueryRelation rel;
                try_parse_relation(rel, true);   // consumes the operator, and a `:layer[:label]` after it
                const bool plain_order = next.type == TokType::LT || next.type == TokType::GT || next.type == TokType::NEQ;
                if (rel.layer.empty() && !plain_order)
                    throw std::runtime_error("A relation between named tokens after :: names its layer: :: " + t.text +
                                             " !>:head b, :: " + t.text + " >>:deps b");
                Token name2 = lexer_.expect(TokType::IDENT);
                TokenQuery::PositionOrder po{t.text, name2.text, op};
                if (!rel.layer.empty()) {
                    po.is_relation = true;
                    po.relation = rel;
                }
                tq.position_orders.push_back(std::move(po));
            } else if (next.type == TokType::DOT) {
                // a.attr ... — could be anchored region filter or alignment
                lexer_.consume(); // consume DOT
                std::string attr1 = lexer_.expect(TokType::IDENT).text;
                // Compose full region attr (handle dotted sub-attrs like feats.Number)
                if (lexer_.peek().type == TokType::DOT) {
                    lexer_.consume();
                    attr1 += "." + lexer_.expect(TokType::IDENT).text;
                }
                // Read comparison operator
                Token op_tok = lexer_.next();
                CompOp op;
                switch (op_tok.type) {
                    case TokType::EQ:   op = CompOp::EQ;  break;
                    case TokType::NEQ:  op = CompOp::NEQ; break;
                    case TokType::LT:   op = CompOp::LT;  break;
                    case TokType::GT:   op = CompOp::GT;  break;
                    case TokType::LTE:  op = CompOp::LTE; break;
                    case TokType::GTE:  op = CompOp::GTE; break;
                    default: throw std::runtime_error("Expected comparison operator in global filter");
                }
                // RHS: string/number → anchored region filter; IDENT → alignment
                Token rhs = lexer_.peek();
                if (rhs.type == TokType::STRING || rhs.type == TokType::NUMBER) {
                    // `:: a.lemma = "x"` (CQP global constraint on a token attribute; region
                    // attributes always have a '_'): a condition on the token labelled a
                    if ((op == CompOp::EQ || op == CompOp::NEQ)
                        && attr1.find('_') == std::string::npos && attr1.find('.') == std::string::npos) {
                        QueryToken* tok = nullptr;
                        for (auto& qt : tq.tokens)
                            if (qt.name == t.text) tok = &qt;
                        if (tok && !tok->is_anchor() && !tok->is_dep_subtree && !tok->has_repetition()) {
                            AttrCondition ac;
                            ac.attr = attr1;
                            Token vt = lexer_.next();
                            std::string v = vt.text;
                            if (op == CompOp::EQ)
                                interpret_quoted_eq_string(ac, std::move(v), opts_.strict_quoted_strings, &vt.raw);
                            else
                                interpret_quoted_neq_string(ac, std::move(v), opts_.strict_quoted_strings, &vt.raw);
                            auto leaf = ConditionNode::make_leaf(std::move(ac));
                            tok->conditions = tok->conditions
                                ? ConditionNode::make_branch(BoolOp::AND, tok->conditions, leaf)
                                : leaf;
                            return;
                        }
                    }
                    // Anchored region filter: :: a.text_lang = "French"
                    GlobalRegionFilter gf;
                    gf.anchor_name = t.text;
                    gf.region_attr = attr1;
                    gf.op = op;
                    read_region_filter_value(gf);
                    tq.global_region_filters.push_back(std::move(gf));
                } else {
                    // Alignment: :: a.upos = b.upos (or != : the values differ)
                    if (op != CompOp::EQ && op != CompOp::NEQ)
                        throw std::runtime_error("Only = and != compare the attributes of two names in a global filter");
                    GlobalAlignmentFilter af;
                    af.op = op;
                    af.name1 = t.text;
                    af.attr1 = attr1;
                    af.name2 = lexer_.expect(TokType::IDENT).text;
                    lexer_.expect(TokType::DOT);
                    af.attr2 = lexer_.expect(TokType::IDENT).text;
                    tq.global_alignment_filters.push_back(std::move(af));
                }
            } else {
                throw std::runtime_error("Expected '<', '>', or '.' after identifier in global filter");
            }
        }
    };

    parse_one();
    while (lexer_.peek().type == TokType::AMP) {
        lexer_.consume();
        parse_one();
    }
}

void Parser::parse_global_filter_text(const std::string& text, TokenQuery& tq, ParserOptions opts) {
    Parser p(text, opts);
    p.parse_global_filters(tq);
    const Token rest = p.lexer_.peek();
    if (rest.type != TokType::END)
        throw std::runtime_error("Unexpected '" + rest.text + "' in the global constraint (:: " + text + ")");
}

} // namespace pando
