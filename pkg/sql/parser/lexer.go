package parser

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// tokenKind classifies lexer tokens.
type tokenKind int

const (
	tEOF tokenKind = iota
	tIdent
	tString
	tInt
	tFloat
	tPlaceholder
	tOp // punctuation and operators; text in token.str
)

// token is one lexical token.
type token struct {
	kind tokenKind
	// str is: identifier (lower-cased unless quoted), decoded string literal
	// contents, numeric literal text, placeholder digits, or operator text.
	str    string
	quoted bool // identifier was double-quoted
	pos    int  // byte offset in the input
	end    int  // byte offset just past the token
}

// lexer turns SQL text into tokens. It is used eagerly: tokenize returns all
// tokens of the input (terminated by a tEOF token).
type lexer struct {
	src string
	pos int
}

func tokenize(src string) ([]token, error) {
	l := &lexer{src: src}
	var toks []token
	for {
		t, err := l.next()
		if err != nil {
			return nil, err
		}
		toks = append(toks, t)
		if t.kind == tEOF {
			return toks, nil
		}
	}
}

func (l *lexer) errorf(pos int, format string, args ...any) error {
	return newError(l.src, pos, "", fmt.Sprintf(format, args...))
}

// skipSpace skips whitespace and comments (-- line and /* nested block */).
func (l *lexer) skipSpace() error {
	for l.pos < len(l.src) {
		c := l.src[l.pos]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			l.pos++
		case c == '-' && strings.HasPrefix(l.src[l.pos:], "--"):
			for l.pos < len(l.src) && l.src[l.pos] != '\n' {
				l.pos++
			}
		case c == '/' && strings.HasPrefix(l.src[l.pos:], "/*"):
			start := l.pos
			depth := 0
			for {
				if l.pos >= len(l.src) {
					return l.errorf(start, "unterminated /* comment")
				}
				if strings.HasPrefix(l.src[l.pos:], "/*") {
					depth++
					l.pos += 2
				} else if strings.HasPrefix(l.src[l.pos:], "*/") {
					depth--
					l.pos += 2
					if depth == 0 {
						break
					}
				} else {
					l.pos++
				}
			}
		default:
			if r, size := utf8.DecodeRuneInString(l.src[l.pos:]); r != utf8.RuneError && unicode.IsSpace(r) {
				l.pos += size
				continue
			}
			return nil
		}
	}
	return nil
}

func isIdentStart(r rune) bool {
	return r == '_' || unicode.IsLetter(r)
}

func isIdentCont(r rune) bool {
	return r == '_' || r == '$' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

// multi-character operators, longest first.
var multiOps = []string{"::", "<>", "!=", "<=", ">=", "||"}

func (l *lexer) next() (token, error) {
	if err := l.skipSpace(); err != nil {
		return token{}, err
	}
	start := l.pos
	if l.pos >= len(l.src) {
		return token{kind: tEOF, pos: start, end: start}, nil
	}
	c := l.src[l.pos]
	mk := func(k tokenKind, s string) (token, error) {
		return token{kind: k, str: s, pos: start, end: l.pos}, nil
	}

	switch {
	case c == '\'':
		s, err := l.scanString(false)
		if err != nil {
			return token{}, err
		}
		return mk(tString, s)
	case (c == 'e' || c == 'E') && l.pos+1 < len(l.src) && l.src[l.pos+1] == '\'':
		l.pos++
		s, err := l.scanString(true)
		if err != nil {
			return token{}, err
		}
		return mk(tString, s)
	case c == '"':
		l.pos++
		var b strings.Builder
		for {
			if l.pos >= len(l.src) {
				return token{}, l.errorf(start, "unterminated quoted identifier")
			}
			ch := l.src[l.pos]
			l.pos++
			if ch == '"' {
				if l.pos < len(l.src) && l.src[l.pos] == '"' {
					b.WriteByte('"')
					l.pos++
					continue
				}
				break
			}
			b.WriteByte(ch)
		}
		if b.Len() == 0 {
			return token{}, l.errorf(start, "zero-length delimited identifier")
		}
		t, _ := mk(tIdent, b.String())
		t.quoted = true
		return t, nil
	case c >= '0' && c <= '9', c == '.' && l.pos+1 < len(l.src) && l.src[l.pos+1] >= '0' && l.src[l.pos+1] <= '9':
		return l.scanNumber()
	case c == '$' && l.pos+1 < len(l.src) && l.src[l.pos+1] >= '0' && l.src[l.pos+1] <= '9':
		l.pos++
		for l.pos < len(l.src) && l.src[l.pos] >= '0' && l.src[l.pos] <= '9' {
			l.pos++
		}
		return mk(tPlaceholder, l.src[start+1:l.pos])
	}

	if r, size := utf8.DecodeRuneInString(l.src[l.pos:]); isIdentStart(r) {
		l.pos += size
		for l.pos < len(l.src) {
			r, size := utf8.DecodeRuneInString(l.src[l.pos:])
			if !isIdentCont(r) {
				break
			}
			l.pos += size
		}
		return mk(tIdent, strings.ToLower(l.src[start:l.pos]))
	}

	for _, op := range multiOps {
		if strings.HasPrefix(l.src[l.pos:], op) {
			l.pos += len(op)
			if op == "!=" {
				op = "<>"
			}
			return mk(tOp, op)
		}
	}
	if strings.ContainsRune("(),;.*+-/%^=<>[]@:", rune(c)) {
		l.pos++
		return mk(tOp, string(c))
	}
	r, _ := utf8.DecodeRuneInString(l.src[l.pos:])
	return token{}, l.errorf(start, "unexpected character %q", r)
}

// scanString scans a '...' literal starting at l.pos (the opening quote).
// With escapes, backslash escapes are processed (E'...' strings).
func (l *lexer) scanString(escapes bool) (string, error) {
	start := l.pos
	l.pos++ // opening quote
	var b strings.Builder
	for {
		if l.pos >= len(l.src) {
			return "", l.errorf(start, "unterminated quoted string")
		}
		ch := l.src[l.pos]
		l.pos++
		switch {
		case ch == '\'':
			if l.pos < len(l.src) && l.src[l.pos] == '\'' {
				b.WriteByte('\'')
				l.pos++
				continue
			}
			return b.String(), nil
		case ch == '\\' && escapes:
			if l.pos >= len(l.src) {
				return "", l.errorf(start, "unterminated quoted string")
			}
			e := l.src[l.pos]
			l.pos++
			switch e {
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			case 'b':
				b.WriteByte('\b')
			case 'f':
				b.WriteByte('\f')
			case 'x':
				n := 0
				v := 0
				for n < 2 && l.pos < len(l.src) && isHex(l.src[l.pos]) {
					v = v*16 + hexVal(l.src[l.pos])
					l.pos++
					n++
				}
				if n == 0 {
					return "", l.errorf(l.pos-2, "invalid hexadecimal escape")
				}
				b.WriteByte(byte(v))
			case 'u', 'U':
				digits := 4
				if e == 'U' {
					digits = 8
				}
				if l.pos+digits > len(l.src) {
					return "", l.errorf(l.pos-2, "invalid Unicode escape")
				}
				v, err := strconv.ParseUint(l.src[l.pos:l.pos+digits], 16, 32)
				if err != nil {
					return "", l.errorf(l.pos-2, "invalid Unicode escape")
				}
				l.pos += digits
				b.WriteRune(rune(v))
			default:
				if e >= '0' && e <= '7' {
					v := int(e - '0')
					for n := 0; n < 2 && l.pos < len(l.src) && l.src[l.pos] >= '0' && l.src[l.pos] <= '7'; n++ {
						v = v*8 + int(l.src[l.pos]-'0')
						l.pos++
					}
					b.WriteByte(byte(v))
				} else {
					b.WriteByte(e)
				}
			}
		default:
			b.WriteByte(ch)
		}
	}
}

func isHex(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func hexVal(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	default:
		return int(c-'A') + 10
	}
}

func (l *lexer) scanNumber() (token, error) {
	start := l.pos
	isFloat := false
	digits := func() {
		for l.pos < len(l.src) && (l.src[l.pos] >= '0' && l.src[l.pos] <= '9' || l.src[l.pos] == '_') {
			l.pos++
		}
	}
	digits()
	// A '.' followed by another '.' is not part of the number (no ranges in
	// SQL, but be safe); "1.x" is not allowed either.
	if l.pos < len(l.src) && l.src[l.pos] == '.' {
		isFloat = true
		l.pos++
		digits()
	}
	if l.pos < len(l.src) && (l.src[l.pos] == 'e' || l.src[l.pos] == 'E') {
		p := l.pos + 1
		if p < len(l.src) && (l.src[p] == '+' || l.src[p] == '-') {
			p++
		}
		if p < len(l.src) && l.src[p] >= '0' && l.src[p] <= '9' {
			isFloat = true
			l.pos = p
			digits()
		}
	}
	if l.pos < len(l.src) {
		if r, _ := utf8.DecodeRuneInString(l.src[l.pos:]); isIdentStart(r) {
			return token{}, l.errorf(start, "trailing junk after numeric literal")
		}
	}
	text := strings.ReplaceAll(l.src[start:l.pos], "_", "")
	if strings.HasPrefix(text, ".") {
		text = "0" + text
	}
	if strings.HasSuffix(text, ".") {
		text += "0"
	}
	kind := tInt
	if isFloat {
		kind = tFloat
	}
	return token{kind: kind, str: text, pos: start, end: l.pos}, nil
}
