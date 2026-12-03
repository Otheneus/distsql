// Package parser is a hand-written lexer and recursive-descent parser for the
// SQL dialect of distsql (a Postgres-flavoured subset with a few CockroachDB
// extensions such as UPSERT, STORING and t@idx). Expressions are parsed by
// precedence climbing using the precedence table in pkg/sql/ast.
//
// Entry points: Parse (multiple ';'-separated statements), ParseOne,
// ParseWithInfo (adds per-statement SQL text and placeholder counts) and
// ParseExpr. Errors are *Error values carrying the position of the offending
// token and SQLSTATE 42601.
package parser

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Otheneus/distsql/pkg/sql/ast"
)

// Parse parses zero or more ';'-separated statements. Empty statements (e.g.
// ";;" or a string of only comments) are skipped, so the result may be empty.
func Parse(sql string) (ast.Statements, error) {
	ps, err := ParseWithInfo(sql)
	if err != nil {
		return nil, err
	}
	out := make(ast.Statements, len(ps))
	for i, p := range ps {
		out[i] = p.AST
	}
	return out, nil
}

// ParseOne parses exactly one statement (a trailing ';' is allowed).
func ParseOne(sql string) (ast.Statement, error) {
	ps, err := ParseWithInfo(sql)
	if err != nil {
		return nil, err
	}
	switch len(ps) {
	case 0:
		return nil, newError(sql, len(sql), "", "syntax error: empty statement")
	case 1:
		return ps[0].AST, nil
	default:
		e := newError(sql, ps[1].Offset, "", "cannot insert multiple commands into a prepared statement")
		return nil, e
	}
}

// Parsed is a statement plus information about its source.
type Parsed struct {
	AST ast.Statement
	// SQL is the source text of this statement (without the trailing ';').
	SQL string
	// Offset is the byte offset of SQL within the input.
	Offset int
	// NumPlaceholders is the highest $n index used in the statement (0 if
	// none). Prepared statements expect this many parameters.
	NumPlaceholders int
}

// ParseWithInfo is like Parse but also returns the source text and
// placeholder count of each statement.
func ParseWithInfo(sql string) ([]Parsed, error) {
	toks, err := tokenize(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{src: sql, toks: toks}
	var out []Parsed
	for {
		for p.acceptOp(";") {
		}
		if p.peek().kind == tEOF {
			return out, nil
		}
		startTok := p.i
		st, err := p.parseStatement()
		if err != nil {
			return nil, err
		}
		if !p.isOp(";") && p.peek().kind != tEOF {
			return nil, p.syntaxError(p.peek(), "")
		}
		maxPH := 0
		for _, t := range p.toks[startTok:p.i] {
			if t.kind == tPlaceholder {
				n, _ := strconv.Atoi(t.str)
				maxPH = max(maxPH, n)
			}
		}
		start, end := p.toks[startTok].pos, p.toks[p.i-1].end
		out = append(out, Parsed{AST: st, SQL: sql[start:end], Offset: start, NumPlaceholders: maxPH})
	}
}

// ParseExpr parses a single scalar expression.
func ParseExpr(sql string) (ast.Expr, error) {
	toks, err := tokenize(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{src: sql, toks: toks}
	e, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != tEOF {
		return nil, p.syntaxError(p.peek(), "")
	}
	return e, nil
}

// ParseType parses a type name such as "VARCHAR(10)" or "double precision".
func ParseType(sql string) (*ast.Type, error) {
	toks, err := tokenize(sql)
	if err != nil {
		return nil, err
	}
	p := &parser{src: sql, toks: toks}
	t, err := p.parseType()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != tEOF {
		return nil, p.syntaxError(p.peek(), "")
	}
	return t, nil
}

// ---------------------------------------------------------------------------
// Token helpers

type parser struct {
	src  string
	toks []token
	i    int
}

func (p *parser) peek() token { return p.toks[p.i] }

func (p *parser) peekN(n int) token {
	if p.i+n < len(p.toks) {
		return p.toks[p.i+n]
	}
	return p.toks[len(p.toks)-1]
}

func (p *parser) next() token {
	t := p.toks[p.i]
	if t.kind != tEOF {
		p.i++
	}
	return t
}

func isKwTok(t token, kw string) bool {
	return t.kind == tIdent && !t.quoted && t.str == kw
}

// isKw reports whether the next tokens are the given keywords.
func (p *parser) isKw(kws ...string) bool {
	for n, kw := range kws {
		if !isKwTok(p.peekN(n), kw) {
			return false
		}
	}
	return true
}

// acceptKw consumes the keyword sequence if present.
func (p *parser) acceptKw(kws ...string) bool {
	if !p.isKw(kws...) {
		return false
	}
	p.i += len(kws)
	return true
}

func (p *parser) expectKw(kws ...string) error {
	for _, kw := range kws {
		if !p.acceptKw(kw) {
			return p.syntaxError(p.peek(), "expected "+strings.ToUpper(kw))
		}
	}
	return nil
}

func (p *parser) isOp(op string) bool {
	t := p.peek()
	return t.kind == tOp && t.str == op
}

func (p *parser) acceptOp(op string) bool {
	if p.isOp(op) {
		p.i++
		return true
	}
	return false
}

func (p *parser) expectOp(op string) error {
	if !p.acceptOp(op) {
		return p.syntaxError(p.peek(), fmt.Sprintf("expected %q", op))
	}
	return nil
}

func (p *parser) tokText(t token) string {
	if t.kind == tEOF {
		return ""
	}
	return p.src[t.pos:t.end]
}

func (p *parser) syntaxError(t token, detail string) error {
	e := newError(p.src, t.pos, p.tokText(t), "syntax error")
	e.Detail = detail
	return e
}

func (p *parser) unsupported(t token, what string) error {
	e := newError(p.src, t.pos, p.tokText(t), "syntax error")
	e.Detail = what + " is not supported"
	return e
}

// ident parses a (non-reserved or quoted) identifier.
func (p *parser) ident() (string, error) {
	t := p.peek()
	if t.kind == tIdent && (t.quoted || !ast.IsReservedKeyword(t.str)) {
		p.i++
		return t.str, nil
	}
	return "", p.syntaxError(t, "expected identifier")
}

// label parses any identifier including reserved keywords (used after AS
// and for variable names).
func (p *parser) label() (string, error) {
	t := p.peek()
	if t.kind == tIdent {
		p.i++
		return t.str, nil
	}
	return "", p.syntaxError(t, "expected identifier")
}

func (p *parser) isIdent() bool {
	t := p.peek()
	return t.kind == tIdent && (t.quoted || !ast.IsReservedKeyword(t.str))
}

func (p *parser) identList() ([]string, error) {
	var out []string
	for {
		n, err := p.ident()
		if err != nil {
			return nil, err
		}
		out = append(out, n)
		if !p.acceptOp(",") {
			return out, nil
		}
	}
}

func (p *parser) parenIdentList() ([]string, error) {
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	l, err := p.identList()
	if err != nil {
		return nil, err
	}
	return l, p.expectOp(")")
}

func (p *parser) tableName() (ast.TableName, error) {
	n, err := p.ident()
	if err != nil {
		return ast.TableName{}, err
	}
	if p.acceptOp(".") {
		n2, err := p.ident()
		if err != nil {
			return ast.TableName{}, err
		}
		return ast.TableName{Schema: n, Name: n2}, nil
	}
	return ast.TableName{Name: n}, nil
}

// ---------------------------------------------------------------------------
// Statements

func (p *parser) parseStatement() (ast.Statement, error) {
	t := p.peek()
	if t.kind == tOp && t.str == "(" {
		return p.parseSelectStmt()
	}
	if t.kind != tIdent || t.quoted {
		return nil, p.syntaxError(t, "")
	}
	switch t.str {
	case "select", "values", "table":
		return p.parseSelectStmt()
	case "insert", "upsert":
		return p.parseInsert()
	case "update":
		return p.parseUpdate()
	case "delete":
		return p.parseDelete()
	case "create":
		return p.parseCreate()
	case "drop":
		return p.parseDrop()
	case "alter":
		return p.parseAlter()
	case "begin":
		p.next()
		if !p.acceptKw("transaction") {
			p.acceptKw("work")
		}
		m, err := p.parseTxnModes()
		return &ast.BeginTxn{Modes: m}, err
	case "start":
		p.next()
		if err := p.expectKw("transaction"); err != nil {
			return nil, err
		}
		m, err := p.parseTxnModes()
		return &ast.BeginTxn{Modes: m}, err
	case "commit", "end":
		p.next()
		if !p.acceptKw("transaction") {
			p.acceptKw("work")
		}
		p.acceptKw("and", "no", "chain")
		return &ast.CommitTxn{}, nil
	case "rollback", "abort":
		p.next()
		if !p.acceptKw("transaction") {
			p.acceptKw("work")
		}
		if p.isKw("to") {
			return nil, p.unsupported(p.peek(), "ROLLBACK TO SAVEPOINT")
		}
		p.acceptKw("and", "no", "chain")
		return &ast.RollbackTxn{}, nil
	case "savepoint", "release":
		return nil, p.unsupported(t, "savepoints")
	case "set":
		return p.parseSet()
	case "reset":
		p.next()
		if p.acceptKw("all") {
			return &ast.ResetVar{Name: "all"}, nil
		}
		n, err := p.varName()
		return &ast.ResetVar{Name: n}, err
	case "show":
		return p.parseShow()
	case "explain":
		return p.parseExplain()
	case "analyze", "analyse":
		p.next()
		tn, err := p.tableName()
		return &ast.Analyze{Table: tn}, err
	case "with":
		return nil, p.unsupported(t, "WITH (common table expressions)")
	}
	return nil, p.syntaxError(t, "")
}

func (p *parser) parseTxnModes() (ast.TxnModes, error) {
	var m ast.TxnModes
	for {
		switch {
		case p.acceptKw("isolation", "level"):
			switch {
			case p.acceptKw("serializable"):
				m.Isolation = ast.Serializable
			case p.acceptKw("snapshot"):
				m.Isolation = ast.Snapshot
			case p.acceptKw("repeatable", "read"):
				m.Isolation = ast.RepeatableRead
			case p.acceptKw("read", "committed"):
				m.Isolation = ast.ReadCommitted
			case p.acceptKw("read", "uncommitted"):
				m.Isolation = ast.ReadUncommitted
			default:
				return m, p.syntaxError(p.peek(), "expected isolation level")
			}
		case p.acceptKw("read", "only"):
			m.Access = ast.ReadOnly
		case p.acceptKw("read", "write"):
			m.Access = ast.ReadWrite
		case p.acceptKw("not", "deferrable"), p.acceptKw("deferrable"):
			// accepted and ignored
		default:
			return m, nil
		}
		p.acceptOp(",")
	}
}

func (p *parser) varName() (string, error) {
	n, err := p.label()
	if err != nil {
		return "", err
	}
	for p.acceptOp(".") {
		n2, err := p.label()
		if err != nil {
			return "", err
		}
		n += "." + n2
	}
	return n, nil
}

func (p *parser) parseSet() (ast.Statement, error) {
	p.next() // SET
	local := false
	if p.acceptKw("local") {
		local = true
	} else {
		p.acceptKw("session")
	}
	if p.acceptKw("transaction") {
		m, err := p.parseTxnModes()
		if err != nil {
			return nil, err
		}
		if m == (ast.TxnModes{}) {
			return nil, p.syntaxError(p.peek(), "expected transaction mode")
		}
		return &ast.SetTransaction{Modes: m}, nil
	}
	s := &ast.SetVar{Local: local}
	if p.acceptKw("time", "zone") {
		s.Name = "timezone"
		if p.acceptKw("local") || p.acceptKw("default") {
			return s, nil
		}
		v, err := p.parseVarValue()
		if err != nil {
			return nil, err
		}
		s.Values = []ast.Expr{v}
		return s, nil
	}
	n, err := p.varName()
	if err != nil {
		return nil, err
	}
	s.Name = n
	if !p.acceptOp("=") && !p.acceptKw("to") {
		return nil, p.syntaxError(p.peek(), "expected = or TO")
	}
	if p.acceptKw("default") {
		return s, nil
	}
	for {
		v, err := p.parseVarValue()
		if err != nil {
			return nil, err
		}
		s.Values = append(s.Values, v)
		if !p.acceptOp(",") {
			return s, nil
		}
	}
}

// parseVarValue parses a SET value: bare words (including keywords such as ON)
// become string literals, everything else is an expression.
func (p *parser) parseVarValue() (ast.Expr, error) {
	t := p.peek()
	if t.kind == tIdent && !(p.peekN(1).kind == tOp && (p.peekN(1).str == "(" || p.peekN(1).str == "." || p.peekN(1).str == "::")) {
		p.next()
		return &ast.StrLit{Value: t.str}, nil
	}
	return p.parseExprPrec(ast.PrecOther)
}

func (p *parser) parseShow() (ast.Statement, error) {
	p.next() // SHOW
	switch {
	case p.acceptKw("tables"):
		return &ast.ShowTables{}, nil
	case p.acceptKw("all"):
		return &ast.ShowVar{Name: "all"}, nil
	case p.acceptKw("transaction", "isolation", "level"):
		return &ast.ShowVar{Name: "transaction_isolation"}, nil
	case p.acceptKw("time", "zone"):
		return &ast.ShowVar{Name: "timezone"}, nil
	case p.acceptKw("columns", "from"):
		tn, err := p.tableName()
		return &ast.ShowColumns{Table: tn}, err
	}
	n, err := p.varName()
	return &ast.ShowVar{Name: n}, err
}

func (p *parser) parseExplain() (ast.Statement, error) {
	p.next() // EXPLAIN
	e := &ast.Explain{}
	if p.isOp("(") && p.peekN(1).kind == tIdent && !isKwTok(p.peekN(1), "select") && !isKwTok(p.peekN(1), "values") {
		p.next()
		for {
			t := p.peek()
			switch {
			case p.acceptKw("analyze"), p.acceptKw("analyse"):
				e.Analyze = true
			case p.acceptKw("verbose"):
				e.Verbose = true
			default:
				return nil, p.syntaxError(t, "unknown EXPLAIN option")
			}
			// optional boolean value
			if p.acceptKw("false") || p.acceptKw("off") {
				if isKwTok(t, "verbose") {
					e.Verbose = false
				} else {
					e.Analyze = false
				}
			} else {
				_ = p.acceptKw("true") || p.acceptKw("on")
			}
			if !p.acceptOp(",") {
				break
			}
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
	} else {
		if p.acceptKw("analyze") || p.acceptKw("analyse") {
			e.Analyze = true
		}
		if p.acceptKw("verbose") {
			e.Verbose = true
		}
	}
	st, err := p.parseStatement()
	if err != nil {
		return nil, err
	}
	e.Stmt = st
	return e, nil
}

// --- DDL

func (p *parser) parseCreate() (ast.Statement, error) {
	p.next() // CREATE
	switch {
	case p.acceptKw("table"):
		return p.parseCreateTable()
	case p.acceptKw("unique", "index"):
		return p.parseCreateIndex(true)
	case p.acceptKw("index"):
		return p.parseCreateIndex(false)
	case p.acceptKw("statistics"):
		// CREATE STATISTICS name FROM table (CockroachDB syntax)
		if _, err := p.ident(); err != nil {
			return nil, err
		}
		if err := p.expectKw("from"); err != nil {
			return nil, err
		}
		tn, err := p.tableName()
		return &ast.Analyze{Table: tn}, err
	}
	return nil, p.syntaxError(p.peek(), "expected TABLE or INDEX")
}

func (p *parser) parseCreateTable() (ast.Statement, error) {
	s := &ast.CreateTable{}
	s.IfNotExists = p.acceptKw("if", "not", "exists")
	var err error
	if s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	for {
		if c, ok, err := p.parseTableConstraint(false); err != nil {
			return nil, err
		} else if ok {
			s.Constraints = append(s.Constraints, c)
		} else {
			cd, err := p.parseColumnDef()
			if err != nil {
				return nil, err
			}
			s.Columns = append(s.Columns, cd)
		}
		if !p.acceptOp(",") {
			break
		}
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	return s, nil
}

// parseTableConstraint parses a table-level constraint if one starts here.
// In ALTER TABLE ADD context (alter=true) the same forms are accepted.
func (p *parser) parseTableConstraint(alter bool) (*ast.TableConstraint, bool, error) {
	c := &ast.TableConstraint{}
	named := false
	if p.acceptKw("constraint") {
		n, err := p.ident()
		if err != nil {
			return nil, false, err
		}
		c.Name, named = n, true
	}
	switch {
	case p.acceptKw("primary", "key"):
		c.Kind = ast.ConstraintPrimaryKey
	case p.acceptKw("unique"):
		c.Kind = ast.ConstraintUnique
		if p.acceptKw("index") && !named {
			if p.isIdent() {
				c.Name, _ = p.ident()
			}
		}
	case !named && p.isIndexDef():
		p.next()
		c.Kind = ast.ConstraintIndex
		if p.isIdent() {
			c.Name, _ = p.ident()
		}
	case p.isKw("foreign") || p.isKw("check") || p.isKw("exclude"):
		return nil, false, p.unsupported(p.peek(), strings.ToUpper(p.peek().str)+" constraints")
	default:
		if named {
			return nil, false, p.syntaxError(p.peek(), "expected PRIMARY KEY or UNIQUE")
		}
		return nil, false, nil
	}
	cols, err := p.parseIndexElems()
	if err != nil {
		return nil, false, err
	}
	c.Columns = cols
	if c.Kind != ast.ConstraintPrimaryKey {
		if c.Storing, err = p.parseStoring(); err != nil {
			return nil, false, err
		}
	}
	return c, true, nil
}

// isIndexDef distinguishes "INDEX [name] (cols)" from a column named index.
func (p *parser) isIndexDef() bool {
	if !p.isKw("index") {
		return false
	}
	isParen := func(t token) bool { return t.kind == tOp && t.str == "(" }
	if isParen(p.peekN(1)) {
		return true
	}
	return p.peekN(1).kind == tIdent && isParen(p.peekN(2)) && p.peekN(3).kind == tIdent
}

func isTypeStart(t token) bool {
	if t.kind != tIdent || t.quoted {
		return false
	}
	switch t.str {
	case "int", "integer", "int2", "int4", "int8", "smallint", "bigint", "real", "float", "float4", "float8",
		"double", "decimal", "numeric", "dec", "text", "string", "varchar", "char", "character", "bool",
		"boolean", "timestamp", "timestamptz", "date", "interval", "bytea", "bytes":
		return true
	}
	return false
}

func (p *parser) parseIndexElems() ([]ast.IndexElem, error) {
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	var out []ast.IndexElem
	for {
		n, err := p.ident()
		if err != nil {
			return nil, err
		}
		e := ast.IndexElem{Column: n}
		if p.acceptKw("desc") {
			e.Desc = true
		} else {
			p.acceptKw("asc")
		}
		out = append(out, e)
		if !p.acceptOp(",") {
			break
		}
	}
	return out, p.expectOp(")")
}

func (p *parser) parseStoring() ([]string, error) {
	if p.acceptKw("storing") || p.acceptKw("include") || p.acceptKw("covering") {
		return p.parenIdentList()
	}
	return nil, nil
}

func (p *parser) parseColumnDef() (*ast.ColumnDef, error) {
	n, err := p.ident()
	if err != nil {
		return nil, err
	}
	typ, err := p.parseType()
	if err != nil {
		return nil, err
	}
	c := &ast.ColumnDef{Name: n, Type: typ}
	for {
		if p.acceptKw("constraint") { // constraint names on columns are accepted and dropped
			if _, err := p.ident(); err != nil {
				return nil, err
			}
		}
		switch {
		case p.acceptKw("not", "null"):
			c.NotNull = true
		case p.acceptKw("null"):
			c.Null = true
		case p.acceptKw("default"):
			e, err := p.parseExprPrec(ast.PrecLike)
			if err != nil {
				return nil, err
			}
			c.Default = e
		case p.acceptKw("primary", "key"):
			c.PrimaryKey = true
		case p.acceptKw("unique"):
			c.Unique = true
		case p.isKw("references") || p.isKw("check") || p.isKw("collate") || p.isKw("generated"):
			return nil, p.unsupported(p.peek(), strings.ToUpper(p.peek().str))
		default:
			if c.NotNull && c.Null {
				return nil, p.syntaxError(p.peek(), "conflicting NULL/NOT NULL declarations for column "+n)
			}
			return c, nil
		}
	}
}

func (p *parser) parseCreateIndex(unique bool) (ast.Statement, error) {
	s := &ast.CreateIndex{Unique: unique}
	s.IfNotExists = p.acceptKw("if", "not", "exists")
	if !p.isKw("on") {
		n, err := p.ident()
		if err != nil {
			return nil, err
		}
		s.Name = n
	} else if s.IfNotExists {
		return nil, p.syntaxError(p.peek(), "IF NOT EXISTS requires an index name")
	}
	if err := p.expectKw("on"); err != nil {
		return nil, err
	}
	var err error
	if s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if p.acceptKw("using") {
		if !p.acceptKw("btree") {
			return nil, p.unsupported(p.peek(), "index method")
		}
	}
	if s.Columns, err = p.parseIndexElems(); err != nil {
		return nil, err
	}
	if s.Storing, err = p.parseStoring(); err != nil {
		return nil, err
	}
	return s, nil
}

func (p *parser) parseDropBehavior() ast.DropBehavior {
	switch {
	case p.acceptKw("cascade"):
		return ast.DropCascade
	case p.acceptKw("restrict"):
		return ast.DropRestrict
	}
	return ast.DropDefault
}

func (p *parser) parseDrop() (ast.Statement, error) {
	p.next() // DROP
	switch {
	case p.acceptKw("table"):
		s := &ast.DropTable{IfExists: p.acceptKw("if", "exists")}
		for {
			tn, err := p.tableName()
			if err != nil {
				return nil, err
			}
			s.Tables = append(s.Tables, tn)
			if !p.acceptOp(",") {
				break
			}
		}
		s.Behavior = p.parseDropBehavior()
		return s, nil
	case p.acceptKw("index"):
		s := &ast.DropIndex{IfExists: p.acceptKw("if", "exists")}
		for {
			var in ast.IndexName
			tn, err := p.tableName()
			if err != nil {
				return nil, err
			}
			if p.acceptOp("@") {
				in.Table = tn
				if in.Index, err = p.ident(); err != nil {
					return nil, err
				}
			} else if tn.Schema != "" {
				return nil, p.syntaxError(p.toks[p.i-1], "use table@index to qualify an index name")
			} else {
				in.Index = tn.Name
			}
			s.Indexes = append(s.Indexes, in)
			if !p.acceptOp(",") {
				break
			}
		}
		s.Behavior = p.parseDropBehavior()
		return s, nil
	}
	return nil, p.syntaxError(p.peek(), "expected TABLE or INDEX")
}

func (p *parser) parseAlter() (ast.Statement, error) {
	p.next() // ALTER
	if err := p.expectKw("table"); err != nil {
		return nil, err
	}
	s := &ast.AlterTable{IfExists: p.acceptKw("if", "exists")}
	var err error
	if s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	for {
		switch {
		case p.acceptKw("add"):
			if p.acceptKw("column") {
				cmd := &ast.AlterAddColumn{IfNotExists: p.acceptKw("if", "not", "exists")}
				if cmd.Column, err = p.parseColumnDef(); err != nil {
					return nil, err
				}
				s.Cmds = append(s.Cmds, cmd)
				break
			}
			c, ok, err := p.parseTableConstraint(true)
			if err != nil {
				return nil, err
			}
			if ok {
				s.Cmds = append(s.Cmds, &ast.AlterAddConstraint{Constraint: c})
				break
			}
			cmd := &ast.AlterAddColumn{IfNotExists: p.acceptKw("if", "not", "exists")}
			if cmd.Column, err = p.parseColumnDef(); err != nil {
				return nil, err
			}
			s.Cmds = append(s.Cmds, cmd)
		case p.acceptKw("drop"):
			if p.isKw("constraint") || p.isKw("index") {
				return nil, p.unsupported(p.peek(), "ALTER TABLE DROP "+strings.ToUpper(p.peek().str))
			}
			p.acceptKw("column")
			cmd := &ast.AlterDropColumn{IfExists: p.acceptKw("if", "exists")}
			if cmd.Column, err = p.ident(); err != nil {
				return nil, err
			}
			cmd.Behavior = p.parseDropBehavior()
			s.Cmds = append(s.Cmds, cmd)
		default:
			return nil, p.syntaxError(p.peek(), "expected ADD or DROP")
		}
		if !p.acceptOp(",") {
			return s, nil
		}
	}
}

// --- DML

func (p *parser) parseInsert() (ast.Statement, error) {
	s := &ast.Insert{}
	if p.next().str == "upsert" {
		s.Upsert = true
	}
	if err := p.expectKw("into"); err != nil {
		return nil, err
	}
	var err error
	if s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if p.acceptKw("as") {
		if s.Alias, err = p.ident(); err != nil {
			return nil, err
		}
	}
	if p.isOp("(") && !p.startsQuery(1) {
		if s.Columns, err = p.parenIdentList(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("default", "values") {
		// Rows stays nil
	} else {
		if s.Rows, err = p.parseSelectStmt(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("on", "conflict") {
		if s.Upsert {
			return nil, p.syntaxError(p.toks[p.i-2], "UPSERT cannot have ON CONFLICT")
		}
		oc := &ast.OnConflict{}
		if p.isOp("(") {
			if oc.Columns, err = p.parenIdentList(); err != nil {
				return nil, err
			}
		}
		if err := p.expectKw("do"); err != nil {
			return nil, err
		}
		switch {
		case p.acceptKw("nothing"):
			oc.DoNothing = true
		case p.acceptKw("update", "set"):
			if len(oc.Columns) == 0 {
				return nil, p.syntaxError(p.peek(), "ON CONFLICT DO UPDATE requires a conflict target")
			}
			if oc.Updates, err = p.parseUpdateExprs(); err != nil {
				return nil, err
			}
			if p.acceptKw("where") {
				if oc.Where, err = p.parseExpr(); err != nil {
					return nil, err
				}
			}
		default:
			return nil, p.syntaxError(p.peek(), "expected NOTHING or UPDATE")
		}
		s.OnConflict = oc
	}
	if s.Returning, err = p.parseReturning(); err != nil {
		return nil, err
	}
	return s, nil
}

func (p *parser) parseUpdateExprs() ([]*ast.UpdateExpr, error) {
	var out []*ast.UpdateExpr
	for {
		n, err := p.ident()
		if err != nil {
			return nil, err
		}
		if p.isOp(".") {
			return nil, p.unsupported(p.peek(), "qualified column in SET")
		}
		if err := p.expectOp("="); err != nil {
			return nil, err
		}
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		out = append(out, &ast.UpdateExpr{Column: n, Expr: e})
		if !p.acceptOp(",") {
			return out, nil
		}
	}
}

func (p *parser) parseReturning() ([]*ast.SelectExpr, error) {
	if !p.acceptKw("returning") {
		return nil, nil
	}
	return p.parseSelectExprs()
}

// parseOptAlias parses [AS] alias for a DML target table; stopKw lists
// keywords that must not be taken as an implicit alias.
func (p *parser) parseOptAlias(stopKw ...string) (string, error) {
	if p.acceptKw("as") {
		return p.ident()
	}
	for _, k := range stopKw {
		if p.isKw(k) {
			return "", nil
		}
	}
	if p.isIdent() {
		return p.ident()
	}
	return "", nil
}

func (p *parser) parseUpdate() (ast.Statement, error) {
	p.next() // UPDATE
	s := &ast.Update{}
	var err error
	if s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if s.Alias, err = p.parseOptAlias("set"); err != nil {
		return nil, err
	}
	if err := p.expectKw("set"); err != nil {
		return nil, err
	}
	if s.Set, err = p.parseUpdateExprs(); err != nil {
		return nil, err
	}
	if p.isKw("from") {
		return nil, p.unsupported(p.peek(), "UPDATE ... FROM")
	}
	if p.acceptKw("where") {
		if s.Where, err = p.parseExpr(); err != nil {
			return nil, err
		}
	}
	if s.Returning, err = p.parseReturning(); err != nil {
		return nil, err
	}
	return s, nil
}

func (p *parser) parseDelete() (ast.Statement, error) {
	p.next() // DELETE
	if err := p.expectKw("from"); err != nil {
		return nil, err
	}
	s := &ast.Delete{}
	var err error
	if s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if s.Alias, err = p.parseOptAlias(); err != nil {
		return nil, err
	}
	if p.isKw("using") {
		return nil, p.unsupported(p.peek(), "DELETE ... USING")
	}
	if p.acceptKw("where") {
		if s.Where, err = p.parseExpr(); err != nil {
			return nil, err
		}
	}
	if s.Returning, err = p.parseReturning(); err != nil {
		return nil, err
	}
	return s, nil
}

// --- Queries

// startsQuery reports whether, skipping n tokens and then any number of '(',
// the next token begins a query (SELECT / VALUES / TABLE).
func (p *parser) startsQuery(n int) bool {
	for {
		t := p.peekN(n)
		if t.kind == tOp && t.str == "(" {
			n++
			continue
		}
		return isKwTok(t, "select") || isKwTok(t, "values") || isKwTok(t, "table") || isKwTok(t, "with")
	}
}

// parseSelectStmt parses a full query: set operations over SELECT / VALUES /
// parenthesized queries, followed by ORDER BY, LIMIT, OFFSET, FOR UPDATE.
func (p *parser) parseSelectStmt() (ast.SelectStatement, error) {
	s, err := p.parseSetExpr(0)
	if err != nil {
		return nil, err
	}
	var order []*ast.OrderBy
	var limit, offset ast.Expr
	hasLimit := false
	if p.acceptKw("order", "by") {
		if order, err = p.parseOrderBy(); err != nil {
			return nil, err
		}
	}
	for {
		switch {
		case p.acceptKw("limit"):
			if hasLimit {
				return nil, p.syntaxError(p.toks[p.i-1], "multiple LIMIT clauses not allowed")
			}
			hasLimit = true
			if !p.acceptKw("all") {
				if limit, err = p.parseExpr(); err != nil {
					return nil, err
				}
			}
			continue
		case p.acceptKw("offset"):
			if offset != nil {
				return nil, p.syntaxError(p.toks[p.i-1], "multiple OFFSET clauses not allowed")
			}
			if offset, err = p.parseExpr(); err != nil {
				return nil, err
			}
			if !p.acceptKw("rows") {
				p.acceptKw("row")
			}
			continue
		}
		break
	}
	lock := ast.LockNone
	if p.isKw("for") {
		p.next()
		switch {
		case p.acceptKw("update"), p.acceptKw("no", "key", "update"):
			lock = ast.LockForUpdate
		case p.acceptKw("share"), p.acceptKw("key", "share"):
			lock = ast.LockForShare
		default:
			return nil, p.syntaxError(p.peek(), "expected UPDATE or SHARE")
		}
		if p.isKw("of") || p.isKw("nowait") || p.isKw("skip") {
			return nil, p.unsupported(p.peek(), "locking options")
		}
	}
	if len(order) == 0 && limit == nil && offset == nil && lock == ast.LockNone {
		return s, nil
	}
	switch t := s.(type) {
	case *ast.Select:
		if (len(order) > 0 && len(t.OrderBy) > 0) || (limit != nil && t.Limit != nil) ||
			(offset != nil && t.Offset != nil) {
			return nil, p.syntaxError(p.peek(), "multiple ORDER BY/LIMIT/OFFSET clauses not allowed")
		}
		if len(order) > 0 {
			t.OrderBy = order
		}
		if limit != nil {
			t.Limit = limit
		}
		if offset != nil {
			t.Offset = offset
		}
		if lock != ast.LockNone {
			t.Locking = lock
		}
	case *ast.SetOp:
		if lock != ast.LockNone {
			return nil, p.unsupported(p.peek(), "FOR UPDATE with UNION/INTERSECT/EXCEPT")
		}
		if (len(order) > 0 && len(t.OrderBy) > 0) || (limit != nil && t.Limit != nil) ||
			(offset != nil && t.Offset != nil) {
			return nil, p.syntaxError(p.peek(), "multiple ORDER BY/LIMIT/OFFSET clauses not allowed")
		}
		if len(order) > 0 {
			t.OrderBy = order
		}
		if limit != nil {
			t.Limit = limit
		}
		if offset != nil {
			t.Offset = offset
		}
	default:
		return nil, p.unsupported(p.peek(), "ORDER BY/LIMIT on a bare VALUES list")
	}
	return s, nil
}

// parseSetExpr parses set operations with INTERSECT binding tighter than
// UNION/EXCEPT. minPrec: 0 = any, 2 = only INTERSECT.
func (p *parser) parseSetExpr(minPrec int) (ast.SelectStatement, error) {
	left, err := p.parseSelectPrimary()
	if err != nil {
		return nil, err
	}
	for {
		var op ast.SetOpKind
		prec := 0
		switch {
		case p.isKw("union"):
			op, prec = ast.Union, 1
		case p.isKw("except"):
			op, prec = ast.Except, 1
		case p.isKw("intersect"):
			op, prec = ast.Intersect, 2
		default:
			return left, nil
		}
		if prec < minPrec {
			return left, nil
		}
		p.next()
		all := p.acceptKw("all")
		if !all {
			p.acceptKw("distinct")
		}
		right, err := p.parseSetExpr(prec + 1)
		if err != nil {
			return nil, err
		}
		left = &ast.SetOp{Op: op, All: all, Left: left, Right: right}
	}
}

func (p *parser) parseSelectPrimary() (ast.SelectStatement, error) {
	switch {
	case p.acceptOp("("):
		s, err := p.parseSelectStmt()
		if err != nil {
			return nil, err
		}
		return s, p.expectOp(")")
	case p.isKw("values"):
		return p.parseValues()
	case p.isKw("select"):
		return p.parseSelectCore()
	case p.acceptKw("table"):
		tn, err := p.tableName()
		if err != nil {
			return nil, err
		}
		return &ast.Select{Exprs: []*ast.SelectExpr{{Expr: &ast.Star{}}}, From: []ast.TableExpr{&ast.AliasedTable{Name: tn}}}, nil
	case p.isKw("with"):
		return nil, p.unsupported(p.peek(), "WITH (common table expressions)")
	}
	return nil, p.syntaxError(p.peek(), "expected SELECT or VALUES")
}

func (p *parser) parseValues() (ast.SelectStatement, error) {
	p.next() // VALUES
	v := &ast.ValuesClause{}
	for {
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		row, err := p.parseExprList()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		if len(v.Rows) > 0 && len(row) != len(v.Rows[0]) {
			return nil, p.syntaxError(p.toks[p.i-1], "VALUES lists must all be the same length")
		}
		v.Rows = append(v.Rows, row)
		if !p.acceptOp(",") {
			return v, nil
		}
	}
}

func (p *parser) parseSelectCore() (ast.SelectStatement, error) {
	p.next() // SELECT
	s := &ast.Select{}
	if p.acceptKw("distinct") {
		if p.isKw("on") {
			return nil, p.unsupported(p.peek(), "DISTINCT ON")
		}
		s.Distinct = true
	} else {
		p.acceptKw("all")
	}
	var err error
	if s.Exprs, err = p.parseSelectExprs(); err != nil {
		return nil, err
	}
	if p.acceptKw("from") {
		for {
			te, err := p.parseTableExpr()
			if err != nil {
				return nil, err
			}
			s.From = append(s.From, te)
			if !p.acceptOp(",") {
				break
			}
		}
	}
	if p.acceptKw("where") {
		if s.Where, err = p.parseExpr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("group", "by") {
		if s.GroupBy, err = p.parseExprList(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("having") {
		if s.Having, err = p.parseExpr(); err != nil {
			return nil, err
		}
	}
	if p.isKw("window") {
		return nil, p.unsupported(p.peek(), "WINDOW")
	}
	return s, nil
}

func (p *parser) parseSelectExprs() ([]*ast.SelectExpr, error) {
	var out []*ast.SelectExpr
	for {
		se := &ast.SelectExpr{}
		if p.acceptOp("*") {
			se.Expr = &ast.Star{}
		} else {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			se.Expr = e
			if _, star := e.(*ast.Star); !star {
				if p.acceptKw("as") {
					if se.As, err = p.label(); err != nil {
						return nil, err
					}
				} else if p.isIdent() {
					se.As, _ = p.ident()
				}
			}
		}
		out = append(out, se)
		if !p.acceptOp(",") {
			return out, nil
		}
	}
}

func (p *parser) parseOrderBy() ([]*ast.OrderBy, error) {
	var out []*ast.OrderBy
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		o := &ast.OrderBy{Expr: e}
		switch {
		case p.acceptKw("asc"):
			o.Direction = ast.Asc
		case p.acceptKw("desc"):
			o.Direction = ast.Desc
		}
		switch {
		case p.acceptKw("nulls", "first"):
			o.Nulls = ast.NullsFirst
		case p.acceptKw("nulls", "last"):
			o.Nulls = ast.NullsLast
		}
		out = append(out, o)
		if !p.acceptOp(",") {
			return out, nil
		}
	}
}

// parseTableExpr parses a FROM item including any chain of joins.
func (p *parser) parseTableExpr() (ast.TableExpr, error) {
	left, err := p.parseTablePrimary()
	if err != nil {
		return nil, err
	}
	for {
		j := &ast.JoinTable{Left: left}
		switch {
		case p.acceptKw("cross", "join"):
			j.Kind = ast.JoinCross
		case p.acceptKw("natural"):
			j.Natural = true
			j.Kind = p.parseJoinKind()
			if j.Kind == 0 {
				return nil, p.syntaxError(p.peek(), "expected JOIN")
			}
		default:
			j.Kind = p.parseJoinKind()
			if j.Kind == 0 {
				return left, nil
			}
		}
		if j.Right, err = p.parseTablePrimary(); err != nil {
			return nil, err
		}
		if j.Kind != ast.JoinCross && !j.Natural {
			switch {
			case p.acceptKw("on"):
				if j.On, err = p.parseExpr(); err != nil {
					return nil, err
				}
			case p.acceptKw("using"):
				if j.Using, err = p.parenIdentList(); err != nil {
					return nil, err
				}
			default:
				return nil, p.syntaxError(p.peek(), "expected ON or USING")
			}
		}
		left = j
	}
}

// parseJoinKind consumes [INNER|LEFT [OUTER]|RIGHT [OUTER]|FULL [OUTER]] JOIN
// and returns 0 if no join keyword is present.
func (p *parser) parseJoinKind() ast.JoinKind {
	switch {
	case p.acceptKw("join"), p.acceptKw("inner", "join"):
		return ast.JoinInner
	case p.acceptKw("left", "join"), p.acceptKw("left", "outer", "join"):
		return ast.JoinLeft
	case p.acceptKw("right", "join"), p.acceptKw("right", "outer", "join"):
		return ast.JoinRight
	case p.acceptKw("full", "join"), p.acceptKw("full", "outer", "join"):
		return ast.JoinFull
	}
	return 0
}

func (p *parser) parseTablePrimary() (ast.TableExpr, error) {
	if p.isOp("(") {
		save := p.i
		if p.startsQuery(1) {
			p.next()
			sel, err := p.parseSelectStmt()
			if err == nil && p.acceptOp(")") {
				dt := &ast.DerivedTable{Select: sel}
				if p.acceptKw("as") || p.isIdent() {
					if dt.As, err = p.ident(); err != nil {
						return nil, err
					}
					if p.isOp("(") {
						if dt.Columns, err = p.parenIdentList(); err != nil {
							return nil, err
						}
					}
				}
				return dt, nil
			}
			p.i = save
		}
		p.next()
		te, err := p.parseTableExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		if p.isKw("as") || p.isIdent() {
			return nil, p.unsupported(p.peek(), "alias on a parenthesized join")
		}
		return te, nil
	}
	if p.isKw("lateral") {
		return nil, p.unsupported(p.peek(), "LATERAL")
	}
	tn, err := p.tableName()
	if err != nil {
		return nil, err
	}
	if p.isOp("(") {
		return nil, p.unsupported(p.peek(), "table functions in FROM")
	}
	at := &ast.AliasedTable{Name: tn}
	if p.acceptKw("as") || p.isIdent() {
		if at.As, err = p.ident(); err != nil {
			return nil, err
		}
		if p.isOp("(") {
			return nil, p.unsupported(p.peek(), "column aliases on a table")
		}
	}
	return at, nil
}

// ---------------------------------------------------------------------------
// Expressions

func (p *parser) parseExpr() (ast.Expr, error) { return p.parseExprPrec(ast.PrecOr) }

func (p *parser) parseExprList() ([]ast.Expr, error) {
	var out []ast.Expr
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		out = append(out, e)
		if !p.acceptOp(",") {
			return out, nil
		}
	}
}

var binaryOps = map[string]ast.BinaryOp{
	"=": ast.OpEq, "<>": ast.OpNe, "<": ast.OpLt, "<=": ast.OpLe, ">": ast.OpGt, ">=": ast.OpGe,
	"||": ast.OpConcat, "+": ast.OpAdd, "-": ast.OpSub, "*": ast.OpMul, "/": ast.OpDiv, "%": ast.OpMod,
	"^": ast.OpPow,
}

// parseExprPrec parses an expression whose infix operators all bind at least
// as tightly as minPrec (precedence climbing).
func (p *parser) parseExprPrec(minPrec int) (ast.Expr, error) {
	left, err := p.parsePrefix()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		switch {
		case t.kind == tOp:
			if t.str == "::" {
				if ast.PrecCast < minPrec {
					return left, nil
				}
				p.next()
				typ, err := p.parseType()
				if err != nil {
					return nil, err
				}
				left = &ast.CastExpr{Expr: left, Type: typ, Syntax: ast.CastShort}
				continue
			}
			op, ok := binaryOps[t.str]
			if !ok {
				if t.str == "[" {
					return nil, p.unsupported(t, "array subscripts")
				}
				return left, nil
			}
			prec := ast.BinaryOpPrecedence(op)
			if prec < minPrec {
				return left, nil
			}
			p.next()
			right, err := p.parseExprPrec(prec + 1)
			if err != nil {
				return nil, err
			}
			left = &ast.BinaryExpr{Op: op, Left: left, Right: right}

		case t.kind == tIdent && !t.quoted:
			switch t.str {
			case "or", "and":
				op := ast.OpOr
				if t.str == "and" {
					op = ast.OpAnd
				}
				prec := ast.BinaryOpPrecedence(op)
				if prec < minPrec {
					return left, nil
				}
				p.next()
				right, err := p.parseExprPrec(prec + 1)
				if err != nil {
					return nil, err
				}
				left = &ast.BinaryExpr{Op: op, Left: left, Right: right}

			case "is", "isnull", "notnull":
				if ast.PrecIs < minPrec {
					return left, nil
				}
				if left, err = p.parseIsTail(left); err != nil {
					return nil, err
				}

			case "not", "between", "in", "like", "ilike":
				not := false
				if t.str == "not" {
					nt := p.peekN(1)
					if !(isKwTok(nt, "between") || isKwTok(nt, "in") || isKwTok(nt, "like") || isKwTok(nt, "ilike")) {
						return left, nil
					}
					not = true
				}
				if ast.PrecLike < minPrec {
					return left, nil
				}
				if not {
					p.next()
				}
				if left, err = p.parseLikeTail(left, not); err != nil {
					return nil, err
				}
			case "similar":
				return nil, p.unsupported(t, "SIMILAR TO")
			default:
				return left, nil
			}
		default:
			return left, nil
		}
	}
}

func (p *parser) parseIsTail(left ast.Expr) (ast.Expr, error) {
	switch p.next().str {
	case "isnull":
		return &ast.IsExpr{Expr: left, What: ast.IsNull}, nil
	case "notnull":
		return &ast.IsExpr{Expr: left, What: ast.IsNull, Not: true}, nil
	}
	not := p.acceptKw("not")
	switch {
	case p.acceptKw("null"), p.acceptKw("unknown"):
		return &ast.IsExpr{Expr: left, Not: not, What: ast.IsNull}, nil
	case p.acceptKw("true"):
		return &ast.IsExpr{Expr: left, Not: not, What: ast.IsTrue}, nil
	case p.acceptKw("false"):
		return &ast.IsExpr{Expr: left, Not: not, What: ast.IsFalse}, nil
	case p.acceptKw("distinct", "from"):
		right, err := p.parseExprPrec(ast.PrecIs + 1)
		if err != nil {
			return nil, err
		}
		op := ast.OpIsDistinctFrom
		if not {
			op = ast.OpIsNotDistinctFrom
		}
		return &ast.BinaryExpr{Op: op, Left: left, Right: right}, nil
	}
	return nil, p.syntaxError(p.peek(), "expected NULL, TRUE, FALSE or DISTINCT FROM after IS")
}

func (p *parser) parseLikeTail(left ast.Expr, not bool) (ast.Expr, error) {
	kw := p.next().str
	switch kw {
	case "between":
		p.acceptKw("asymmetric")
		if p.isKw("symmetric") {
			return nil, p.unsupported(p.peek(), "BETWEEN SYMMETRIC")
		}
		low, err := p.parseExprPrec(ast.PrecLike + 1)
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("and"); err != nil {
			return nil, err
		}
		high, err := p.parseExprPrec(ast.PrecLike + 1)
		if err != nil {
			return nil, err
		}
		return &ast.BetweenExpr{Expr: left, Not: not, Low: low, High: high}, nil
	case "in":
		if !p.isOp("(") {
			return nil, p.syntaxError(p.peek(), "expected ( after IN")
		}
		in := &ast.InExpr{Expr: left, Not: not}
		if sub, ok, err := p.tryParenQuery(); err != nil {
			return nil, err
		} else if ok {
			in.Subquery = sub
			return in, nil
		}
		p.next() // (
		list, err := p.parseExprList()
		if err != nil {
			return nil, err
		}
		in.List = list
		return in, p.expectOp(")")
	default: // like, ilike
		right, err := p.parseExprPrec(ast.PrecLike + 1)
		if err != nil {
			return nil, err
		}
		if p.isKw("escape") {
			return nil, p.unsupported(p.peek(), "LIKE ... ESCAPE")
		}
		var op ast.BinaryOp
		switch {
		case kw == "like" && !not:
			op = ast.OpLike
		case kw == "like":
			op = ast.OpNotLike
		case !not:
			op = ast.OpILike
		default:
			op = ast.OpNotILike
		}
		return &ast.BinaryExpr{Op: op, Left: left, Right: right}, nil
	}
}

// tryParenQuery parses "( query )" if the input at '(' is a parenthesized
// query; otherwise it leaves the position unchanged and returns ok=false so
// the caller can parse a parenthesized expression instead (this handles e.g.
// "((SELECT 1) + 1)").
func (p *parser) tryParenQuery() (ast.SelectStatement, bool, error) {
	if !p.isOp("(") || !p.startsQuery(1) {
		return nil, false, nil
	}
	save := p.i
	p.next()
	sel, err := p.parseSelectStmt()
	if err == nil {
		if p.acceptOp(")") {
			return sel, true, nil
		}
		err = p.syntaxError(p.peek(), `expected ")"`)
	}
	p.i = save
	if p.peekN(1).kind == tOp {
		// "((": may be an expression that merely starts with a subquery.
		return nil, false, nil
	}
	return nil, false, err
}

func (p *parser) parsePrefix() (ast.Expr, error) {
	t := p.peek()
	switch {
	case isKwTok(t, "not"):
		p.next()
		e, err := p.parseExprPrec(ast.PrecNot)
		if err != nil {
			return nil, err
		}
		return &ast.UnaryExpr{Op: ast.OpNot, Expr: e}, nil
	case t.kind == tOp && (t.str == "-" || t.str == "+"):
		p.next()
		e, err := p.parseExprPrec(ast.PrecUnary)
		if err != nil {
			return nil, err
		}
		op := ast.OpNeg
		if t.str == "+" {
			op = ast.OpPlus
		}
		return &ast.UnaryExpr{Op: op, Expr: e}, nil
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (ast.Expr, error) {
	t := p.peek()
	switch t.kind {
	case tInt:
		p.next()
		return &ast.NumLit{Text: t.str}, nil
	case tFloat:
		p.next()
		return &ast.NumLit{Text: t.str, IsFloat: true}, nil
	case tString:
		p.next()
		return &ast.StrLit{Value: t.str}, nil
	case tPlaceholder:
		p.next()
		n, err := strconv.Atoi(t.str)
		if err != nil || n < 1 || n > 65535 {
			return nil, newError(p.src, t.pos, p.tokText(t), "invalid placeholder index")
		}
		return &ast.Placeholder{Index: n}, nil
	case tOp:
		if t.str == "(" {
			if sub, ok, err := p.tryParenQuery(); err != nil {
				return nil, err
			} else if ok {
				return &ast.SubqueryExpr{Select: sub}, nil
			}
			p.next()
			list, err := p.parseExprList()
			if err != nil {
				return nil, err
			}
			if err := p.expectOp(")"); err != nil {
				return nil, err
			}
			if len(list) == 1 {
				return list[0], nil
			}
			return &ast.Tuple{Exprs: list}, nil
		}
		return nil, p.syntaxError(t, "")
	case tIdent:
		return p.parseIdentPrimary()
	}
	return nil, p.syntaxError(t, "")
}

func (p *parser) parseIdentPrimary() (ast.Expr, error) {
	t := p.peek()
	if !t.quoted {
		switch t.str {
		case "true", "false":
			p.next()
			return &ast.BoolLit{Value: t.str == "true"}, nil
		case "null":
			p.next()
			return &ast.NullLit{}, nil
		case "default":
			p.next()
			return &ast.DefaultVal{}, nil
		case "case":
			return p.parseCase()
		case "cast":
			p.next()
			if err := p.expectOp("("); err != nil {
				return nil, err
			}
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expectKw("as"); err != nil {
				return nil, err
			}
			typ, err := p.parseType()
			if err != nil {
				return nil, err
			}
			return &ast.CastExpr{Expr: e, Type: typ, Syntax: ast.CastExplicit}, p.expectOp(")")
		case "exists":
			p.next()
			sub, ok, err := p.tryParenQuery()
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, p.syntaxError(p.peek(), "expected subquery after EXISTS")
			}
			return &ast.ExistsExpr{Subquery: sub}, nil
		case "row":
			if p.peekN(1).kind == tOp && p.peekN(1).str == "(" {
				p.next()
				p.next()
				list, err := p.parseExprList()
				if err != nil {
					return nil, err
				}
				return &ast.Tuple{Exprs: list}, p.expectOp(")")
			}
		case "any", "some", "all", "array":
			return nil, p.unsupported(t, strings.ToUpper(t.str))
		}
		if ast.IsBareFunc(t.str) {
			p.next()
			f := &ast.FuncExpr{Name: t.str}
			if p.acceptOp("(") {
				if !p.acceptOp(")") {
					args, err := p.parseExprList()
					if err != nil {
						return nil, err
					}
					f.Args = args
					if err := p.expectOp(")"); err != nil {
						return nil, err
					}
				}
			}
			return f, nil
		}
		// Typed literal: DATE '2024-01-01', TIMESTAMP '...', INTERVAL '1 day'.
		if isTypeStart(t) {
			save := p.i
			if typ, err := p.parseType(); err == nil && p.peek().kind == tString {
				s := p.next()
				return &ast.CastExpr{Expr: &ast.StrLit{Value: s.str}, Type: typ, Syntax: ast.CastPrefix}, nil
			}
			p.i = save
		}
		if ast.IsReservedKeyword(t.str) {
			return nil, p.syntaxError(t, "")
		}
	}
	p.next()
	name := t.str
	switch {
	case p.isOp("("):
		return p.parseFuncCall(name)
	case p.isOp("."):
		p.next()
		if p.acceptOp("*") {
			return &ast.Star{Table: name}, nil
		}
		col, err := p.ident()
		if err != nil {
			return nil, err
		}
		if p.isOp(".") || p.isOp("(") {
			return nil, p.unsupported(p.peek(), "qualified names with more than two parts")
		}
		return &ast.ColumnRef{Table: name, Column: col}, nil
	}
	return &ast.ColumnRef{Column: name}, nil
}

func (p *parser) parseFuncCall(name string) (ast.Expr, error) {
	p.next() // (
	f := &ast.FuncExpr{Name: name}
	if p.acceptOp(")") {
		return f, nil
	}
	if p.acceptOp("*") {
		f.Star = true
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		return f, nil
	}
	if p.acceptKw("distinct") {
		f.Distinct = true
	} else {
		p.acceptKw("all")
	}
	args, err := p.parseExprList()
	if err != nil {
		return nil, err
	}
	f.Args = args
	if p.isKw("order") {
		return nil, p.unsupported(p.peek(), "ORDER BY inside aggregate")
	}
	if err := p.expectOp(")"); err != nil {
		return nil, err
	}
	if p.isKw("over") || p.isKw("filter") || p.isKw("within") {
		return nil, p.unsupported(p.peek(), strings.ToUpper(p.peek().str))
	}
	return f, nil
}

func (p *parser) parseCase() (ast.Expr, error) {
	p.next() // CASE
	c := &ast.CaseExpr{}
	var err error
	if !p.isKw("when") {
		if c.Operand, err = p.parseExpr(); err != nil {
			return nil, err
		}
	}
	for p.acceptKw("when") {
		w := &ast.When{}
		if w.Cond, err = p.parseExpr(); err != nil {
			return nil, err
		}
		if err := p.expectKw("then"); err != nil {
			return nil, err
		}
		if w.Result, err = p.parseExpr(); err != nil {
			return nil, err
		}
		c.Whens = append(c.Whens, w)
	}
	if len(c.Whens) == 0 {
		return nil, p.syntaxError(p.peek(), "expected WHEN")
	}
	if p.acceptKw("else") {
		if c.Else, err = p.parseExpr(); err != nil {
			return nil, err
		}
	}
	return c, p.expectKw("end")
}

// ---------------------------------------------------------------------------
// Types

func (p *parser) parseTypeParams() ([]int, error) {
	if !p.acceptOp("(") {
		return nil, nil
	}
	var out []int
	for {
		t := p.peek()
		if t.kind != tInt {
			return nil, p.syntaxError(t, "expected integer type modifier")
		}
		p.next()
		n, err := strconv.Atoi(t.str)
		if err != nil {
			return nil, p.syntaxError(t, "type modifier out of range")
		}
		out = append(out, n)
		if !p.acceptOp(",") {
			break
		}
	}
	return out, p.expectOp(")")
}

func (p *parser) parseType() (*ast.Type, error) {
	t := p.peek()
	if t.kind != tIdent || t.quoted {
		return nil, p.syntaxError(t, "expected type name")
	}
	p.next()
	typ := &ast.Type{}
	noParams := func() error {
		if p.isOp("(") {
			return p.syntaxError(p.peek(), "type does not take modifiers")
		}
		return nil
	}
	switch t.str {
	case "int", "integer", "int4":
		typ.Kind = ast.TypeInt4
	case "bigint", "int8":
		typ.Kind = ast.TypeInt8
	case "smallint", "int2":
		typ.Kind = ast.TypeInt2
	case "real", "float4":
		typ.Kind = ast.TypeFloat4
	case "float8":
		typ.Kind = ast.TypeFloat8
	case "double":
		if err := p.expectKw("precision"); err != nil {
			return nil, err
		}
		typ.Kind = ast.TypeFloat8
	case "float":
		typ.Kind = ast.TypeFloat8
		ps, err := p.parseTypeParams()
		if err != nil {
			return nil, err
		}
		if len(ps) > 1 {
			return nil, p.syntaxError(p.toks[p.i-1], "FLOAT takes one modifier")
		}
		if len(ps) == 1 {
			switch {
			case ps[0] < 1 || ps[0] > 53:
				return nil, p.syntaxError(p.toks[p.i-1], "precision for type float must be between 1 and 53 bits")
			case ps[0] <= 24:
				typ.Kind = ast.TypeFloat4
			}
		}
		return typ, nil
	case "decimal", "numeric", "dec":
		typ.Kind = ast.TypeDecimal
		ps, err := p.parseTypeParams()
		if err != nil {
			return nil, err
		}
		switch len(ps) {
		case 0:
		case 1, 2:
			typ.Precision = ps[0]
			if len(ps) == 2 {
				typ.Scale = ps[1]
			}
			if typ.Precision < 1 || typ.Precision > 1000 || typ.Scale < 0 || typ.Scale > typ.Precision {
				return nil, p.syntaxError(p.toks[p.i-1], "invalid NUMERIC precision/scale")
			}
		default:
			return nil, p.syntaxError(p.toks[p.i-1], "NUMERIC takes at most two modifiers")
		}
		return typ, nil
	case "text", "string":
		typ.Kind = ast.TypeText
	case "varchar", "char", "character":
		typ.Kind = ast.TypeChar
		if t.str == "varchar" || p.acceptKw("varying") {
			typ.Kind = ast.TypeVarchar
		}
		ps, err := p.parseTypeParams()
		if err != nil {
			return nil, err
		}
		if len(ps) > 1 || (len(ps) == 1 && ps[0] < 1) {
			return nil, p.syntaxError(p.toks[p.i-1], "invalid length")
		}
		if len(ps) == 1 {
			typ.Length = ps[0]
		}
		return typ, nil
	case "bool", "boolean":
		typ.Kind = ast.TypeBool
	case "timestamp", "timestamptz":
		typ.Kind = ast.TypeTimestamp
		if t.str == "timestamptz" {
			typ.Kind = ast.TypeTimestampTZ
		}
		if _, err := p.parseTypeParams(); err != nil { // precision accepted and ignored
			return nil, err
		}
		if t.str == "timestamp" {
			switch {
			case p.acceptKw("with", "time", "zone"):
				typ.Kind = ast.TypeTimestampTZ
			case p.acceptKw("without", "time", "zone"):
			}
		}
		return typ, nil
	case "date":
		typ.Kind = ast.TypeDate
	case "interval":
		typ.Kind = ast.TypeInterval
	case "bytea", "bytes":
		typ.Kind = ast.TypeBytes
	default:
		return nil, p.syntaxError(t, "unknown type name")
	}
	if err := noParams(); err != nil {
		return nil, err
	}
	if p.isOp("[") {
		return nil, p.unsupported(p.peek(), "array types")
	}
	return typ, nil
}
