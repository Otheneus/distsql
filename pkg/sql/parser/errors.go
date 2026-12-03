package parser

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// Error is a syntax error. It implements SQLState() (always "42601",
// syntax_error) and Position() so pgwire can report it to clients the way
// Postgres does.
type Error struct {
	Msg  string // e.g. "syntax error" or "unterminated quoted string"
	Near string // text of the offending token; "" at end of input
	// Offset is the byte offset in the input; Line and Column are 1-based
	// (Column counts characters, not bytes).
	Offset       int
	Line, Column int
	charPos      int
	// Detail is optional extra context (e.g. "expected FROM").
	Detail string
}

func newError(src string, offset int, near, msg string) *Error {
	if offset > len(src) {
		offset = len(src)
	}
	line := 1 + strings.Count(src[:offset], "\n")
	lineStart := strings.LastIndexByte(src[:offset], '\n') + 1
	col := 1 + utf8.RuneCountInString(src[lineStart:offset])
	return &Error{Msg: msg, Near: near, Offset: offset, Line: line, Column: col,
		charPos: utf8.RuneCountInString(src[:offset]) + 1}
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString(e.Msg)
	if e.Msg == "syntax error" || strings.HasPrefix(e.Msg, "syntax error") {
		if e.Near == "" {
			b.WriteString(" at end of input")
		} else {
			fmt.Fprintf(&b, " at or near %q", e.Near)
		}
	}
	fmt.Fprintf(&b, " (line %d, column %d)", e.Line, e.Column)
	if e.Detail != "" {
		b.WriteString(": ")
		b.WriteString(e.Detail)
	}
	return b.String()
}

// SQLState returns the Postgres error code for syntax errors.
func (e *Error) SQLState() string { return "42601" }

// Position returns the 1-based character position of the error in the query,
// as reported in the Postgres ErrorResponse 'P' field.
func (e *Error) Position() int { return e.charPos }
