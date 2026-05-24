// Package sqlparse provides lightweight SQL classification and partition-hint
// extraction for routing decisions. It is intentionally simple — it looks only
// at the first keyword and basic WHERE clause patterns. For production use
// where correctness matters more than speed, replace with a full SQL parser
// such as github.com/pganalyze/pg_query_go or pingcap/tidb/parser.
package sqlparse

import (
	"strings"
	"unicode"
)

// QueryType classifies what a SQL statement does.
type QueryType int

const (
	QueryRead    QueryType = iota // SELECT, FROM, EXPLAIN, SHOW, WITH, DESCRIBE
	QueryWrite                    // INSERT, UPDATE, DELETE, COPY, MERGE
	QueryDDL                      // CREATE, DROP, ALTER, TRUNCATE, VACUUM
	QueryUnknown                  // anything else
)

func (q QueryType) String() string {
	switch q {
	case QueryRead:
		return "read"
	case QueryWrite:
		return "write"
	case QueryDDL:
		return "ddl"
	default:
		return "unknown"
	}
}

// IsWrite returns true if the query modifies data or structure.
func (q QueryType) IsWrite() bool { return q == QueryWrite || q == QueryDDL }

var (
	readVerbs  = set("select", "from", "with", "explain", "show", "describe", "summarize", "pragma")
	writeVerbs = set("insert", "update", "delete", "merge", "copy")
	ddlVerbs   = set("create", "drop", "alter", "truncate", "vacuum", "analyze", "call", "attach", "detach")
)

func set(words ...string) map[string]struct{} {
	m := make(map[string]struct{}, len(words))
	for _, w := range words {
		m[w] = struct{}{}
	}
	return m
}

// Classify returns the QueryType of sql by inspecting its leading keyword.
func Classify(sql string) QueryType {
	verb := firstWord(sql)
	switch {
	case inSet(verb, readVerbs):
		return QueryRead
	case inSet(verb, writeVerbs):
		return QueryWrite
	case inSet(verb, ddlVerbs):
		return QueryDDL
	default:
		return QueryUnknown
	}
}

// PartitionHint holds a simple column = value condition parsed from WHERE.
type PartitionHint struct {
	Column string
	Value  string
}

// ExtractPartitionHints scans sql for patterns of the form `column = 'literal'`
// or `column = literal` and returns all matches for the given column name.
//
// The implementation is deliberately naive: it works on the lowercased SQL
// string without building a parse tree. It handles:
//   - single-quoted string literals: col = 'value'
//   - double-quoted string literals: col = "value"
//   - bare numeric/date literals:    col = 2024-01-01
//
// Limitations: it will miss computed expressions and sub-selects.
func ExtractPartitionHints(sql, column string) []PartitionHint {
	if column == "" || sql == "" {
		return nil
	}

	var hints []PartitionHint
	lower := strings.ToLower(sql)
	col := strings.ToLower(column)
	colLen := len(col)
	search := lower

	for i := 0; i < len(search); {
		pos := strings.Index(search[i:], col)
		if pos < 0 {
			break
		}
		abs := i + pos

		// Ensure the column name is word-bounded on both sides.
		if abs > 0 && isIdentRune(rune(lower[abs-1])) {
			i = abs + 1
			continue
		}
		afterCol := abs + colLen
		if afterCol < len(lower) && isIdentRune(rune(lower[afterCol])) {
			i = abs + 1
			continue
		}

		// Skip whitespace then look for '='
		rest := strings.TrimLeftFunc(lower[afterCol:], unicode.IsSpace)
		if !strings.HasPrefix(rest, "=") || strings.HasPrefix(rest, "==") {
			i = abs + 1
			continue
		}

		val := strings.TrimLeftFunc(rest[1:], unicode.IsSpace)
		lit := extractLiteral(val)
		if lit != "" {
			hints = append(hints, PartitionHint{Column: column, Value: lit})
		}
		i = abs + 1
	}
	return hints
}

// firstWord returns the first whitespace/paren-delimited word of s, lower-cased.
func firstWord(s string) string {
	s = strings.TrimLeftFunc(s, unicode.IsSpace)
	end := strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) || r == '('
	})
	if end < 0 {
		return strings.ToLower(s)
	}
	return strings.ToLower(s[:end])
}

func inSet(word string, m map[string]struct{}) bool {
	_, ok := m[word]
	return ok
}

func isIdentRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_'
}

// extractLiteral extracts a SQL literal from the start of s.
// It handles single-quoted, double-quoted, and bare literals.
func extractLiteral(s string) string {
	if len(s) == 0 {
		return ""
	}
	quote := rune(s[0])
	if quote == '\'' || quote == '"' {
		// Scan forward, respecting doubled-quote escapes.
		for i := 1; i < len(s); i++ {
			if rune(s[i]) == quote {
				if i+1 < len(s) && rune(s[i+1]) == quote {
					i++ // escaped quote
					continue
				}
				return s[1:i]
			}
		}
		return "" // unterminated literal
	}
	// Bare literal: read until whitespace or SQL punctuation.
	end := strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) || r == ')' || r == ',' || r == ';' || r == '\''
	})
	if end < 0 {
		return s
	}
	return s[:end]
}
