// Package ast defines the abstract syntax tree produced by pkg/sql/parser.
//
// # Overview
//
// Every node implements Node (Format + String). Statements implement
// Statement, scalar expressions implement Expr, FROM-clause items implement
// TableExpr, and query bodies (SELECT, VALUES, UNION ...) implement
// SelectStatement.
//
// Formatting: String() renders a node back to SQL that the parser accepts and
// that parses to an equal tree (parse -> String -> parse is the identity, this
// is enforced by the parser's round-trip tests). Expressions are printed with
// the minimum parentheses needed under the parser's operator precedence, and
// identifiers are double-quoted only when necessary (see FormatName).
//
// Conventions the planner can rely on:
//   - Unquoted identifiers are lower-cased by the parser; quoted identifiers
//     keep their exact spelling. All Name/Column/Table strings below are
//     therefore already normalized and should be compared case-sensitively.
//   - Function names (FuncExpr.Name) are lower-case.
//   - Literals keep their source text (NumLit.Text) so no precision is lost;
//     use NumLit.Int64 / NumLit.Float64 to convert.
//   - Placeholders $1..$n are *Placeholder with 1-based Index.
//   - Optional sub-trees are nil when absent (Where, Having, Limit, ...).
//   - Nodes are plain structs with exported fields; the planner may construct
//     or rewrite them freely.
package ast

import (
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// Core interfaces

// Node is implemented by every AST node.
type Node interface {
	// Format appends the SQL text of the node to b.
	Format(b *strings.Builder)
	// String returns the SQL text of the node.
	String() string
}

// Statement is a top-level SQL statement.
type Statement interface {
	Node
	// StatementTag returns the command tag word(s) Postgres uses for this kind
	// of statement, e.g. "SELECT", "INSERT", "CREATE TABLE". The executor
	// appends row counts where Postgres does ("INSERT 0 3", "SELECT 5").
	StatementTag() string
	statementNode()
}

// Expr is a scalar expression.
type Expr interface {
	Node
	exprNode()
}

// TableExpr is an item in a FROM clause: a table reference, a derived table
// (subquery) or a join.
type TableExpr interface {
	Node
	tableExprNode()
}

// SelectStatement is a query body: *Select, *ValuesClause or *SetOp.
// It is also a Statement.
type SelectStatement interface {
	Statement
	selectStatementNode()
}

// Statements is a list of statements (the result of parsing a multi-statement
// string). Its String joins the statements with "; ".
type Statements []Statement

func (s Statements) String() string {
	var b strings.Builder
	for i, st := range s {
		if i > 0 {
			b.WriteString("; ")
		}
		st.Format(&b)
	}
	return b.String()
}

// ---------------------------------------------------------------------------
// Names

// TableName is a possibly schema-qualified table name.
type TableName struct {
	Schema string // optional, "" when unqualified
	Name   string
}

func (n TableName) Format(b *strings.Builder) {
	if n.Schema != "" {
		FormatName(b, n.Schema)
		b.WriteByte('.')
	}
	FormatName(b, n.Name)
}

func (n TableName) String() string { return nodeString(n) }

// FormatName writes an identifier, double-quoting it when it is not a plain
// lower-case identifier or when it is a reserved keyword.
func FormatName(b *strings.Builder, name string) {
	if !needsQuoting(name) {
		b.WriteString(name)
		return
	}
	b.WriteByte('"')
	b.WriteString(strings.ReplaceAll(name, `"`, `""`))
	b.WriteByte('"')
}

func needsQuoting(name string) bool {
	if name == "" {
		return true
	}
	for i, c := range name {
		switch {
		case c >= 'a' && c <= 'z', c == '_':
		case (c >= '0' && c <= '9') || c == '$':
			if i == 0 {
				return true
			}
		default:
			return true
		}
	}
	return IsReservedKeyword(name)
}

// reservedKeywords cannot be used as unquoted identifiers (column, table,
// alias names). The parser and FormatName share this list.
var reservedKeywords = map[string]bool{}

func init() {
	for _, k := range strings.Fields(`all analyse analyze and any array as asc asymmetric both case cast check
		collate column constraint create cross current_catalog current_date current_role current_time
		current_timestamp current_user default deferrable desc distinct do else end except exists false
		fetch for foreign from full grant group having ilike in initially inner intersect into is isnull
		join lateral leading left like limit localtime localtimestamp natural not notnull null offset on
		only or order outer placing primary references returning right select session_user some symmetric
		table then to trailing true union unique user using values variadic when where window with between`) {
		reservedKeywords[k] = true
	}
}

// IsReservedKeyword reports whether the lower-case word is reserved.
func IsReservedKeyword(word string) bool { return reservedKeywords[word] }

func formatNameList(b *strings.Builder, names []string) {
	for i, n := range names {
		if i > 0 {
			b.WriteString(", ")
		}
		FormatName(b, n)
	}
}

func nodeString(n Node) string {
	var b strings.Builder
	n.Format(&b)
	return b.String()
}

// ---------------------------------------------------------------------------
// Types

// TypeKind enumerates the SQL column types the system supports.
type TypeKind int

const (
	TypeInvalid     TypeKind = iota
	TypeInt2                 // SMALLINT, INT2
	TypeInt4                 // INT, INTEGER, INT4 (Postgres semantics: 32 bit)
	TypeInt8                 // BIGINT, INT8
	TypeFloat4               // REAL, FLOAT4
	TypeFloat8               // DOUBLE PRECISION, FLOAT, FLOAT8
	TypeDecimal              // DECIMAL/NUMERIC[(Precision[, Scale])]
	TypeText                 // TEXT, STRING
	TypeVarchar              // VARCHAR[(Length)], CHARACTER VARYING
	TypeChar                 // CHAR[(Length)], CHARACTER (Length defaults to 1 in PG semantics; 0 here means unspecified)
	TypeBool                 // BOOL, BOOLEAN
	TypeTimestamp            // TIMESTAMP [WITHOUT TIME ZONE]
	TypeTimestampTZ          // TIMESTAMPTZ, TIMESTAMP WITH TIME ZONE
	TypeDate                 // DATE
	TypeInterval             // INTERVAL
	TypeBytes                // BYTEA, BYTES
)

// Type is a column / cast target type.
type Type struct {
	Kind TypeKind
	// Precision and Scale apply to TypeDecimal; 0 means unspecified.
	Precision, Scale int
	// Length applies to TypeVarchar and TypeChar; 0 means unspecified.
	Length int
}

var typeNames = map[TypeKind]string{
	TypeInt2: "SMALLINT", TypeInt4: "INT", TypeInt8: "BIGINT", TypeFloat4: "REAL",
	TypeFloat8: "DOUBLE PRECISION", TypeDecimal: "DECIMAL", TypeText: "TEXT", TypeVarchar: "VARCHAR",
	TypeChar: "CHAR", TypeBool: "BOOL", TypeTimestamp: "TIMESTAMP", TypeTimestampTZ: "TIMESTAMPTZ",
	TypeDate: "DATE", TypeInterval: "INTERVAL", TypeBytes: "BYTEA",
}

func (t *Type) Format(b *strings.Builder) {
	name, ok := typeNames[t.Kind]
	if !ok {
		name = "INVALID"
	}
	b.WriteString(name)
	switch {
	case t.Kind == TypeDecimal && t.Precision > 0:
		b.WriteString("(" + strconv.Itoa(t.Precision))
		if t.Scale > 0 {
			b.WriteString(", " + strconv.Itoa(t.Scale))
		}
		b.WriteByte(')')
	case (t.Kind == TypeVarchar || t.Kind == TypeChar) && t.Length > 0:
		b.WriteString("(" + strconv.Itoa(t.Length) + ")")
	}
}

func (t *Type) String() string { return nodeString(t) }

// IsInteger reports whether the type is INT2/INT4/INT8.
func (t *Type) IsInteger() bool {
	return t.Kind == TypeInt2 || t.Kind == TypeInt4 || t.Kind == TypeInt8
}

// IsString reports whether the type is TEXT/VARCHAR/CHAR.
func (t *Type) IsString() bool {
	return t.Kind == TypeText || t.Kind == TypeVarchar || t.Kind == TypeChar
}

// ---------------------------------------------------------------------------
// DDL

// CreateTable is CREATE TABLE [IF NOT EXISTS] name (defs...).
type CreateTable struct {
	IfNotExists bool
	Table       TableName
	Columns     []*ColumnDef
	// Constraints holds table-level constraints/indexes: PRIMARY KEY (...),
	// UNIQUE (...), INDEX name (...) [STORING (...)]. Column-level PRIMARY KEY
	// and UNIQUE are recorded on the ColumnDef instead.
	Constraints []*TableConstraint
}

// ColumnDef is a column definition in CREATE TABLE / ALTER TABLE ADD COLUMN.
type ColumnDef struct {
	Name       string
	Type       *Type
	NotNull    bool // NOT NULL (also implied by PrimaryKey, but not set by the parser)
	Null       bool // explicit NULL
	Default    Expr // nil when absent
	PrimaryKey bool // column-level PRIMARY KEY
	Unique     bool // column-level UNIQUE
}

func (c *ColumnDef) Format(b *strings.Builder) {
	FormatName(b, c.Name)
	b.WriteByte(' ')
	c.Type.Format(b)
	if c.NotNull {
		b.WriteString(" NOT NULL")
	}
	if c.Null {
		b.WriteString(" NULL")
	}
	if c.Default != nil {
		b.WriteString(" DEFAULT ")
		formatExpr(b, c.Default, precCmp+1)
	}
	if c.PrimaryKey {
		b.WriteString(" PRIMARY KEY")
	}
	if c.Unique {
		b.WriteString(" UNIQUE")
	}
}

func (c *ColumnDef) String() string { return nodeString(c) }

// ConstraintKind distinguishes TableConstraint variants.
type ConstraintKind int

const (
	ConstraintPrimaryKey ConstraintKind = iota + 1
	ConstraintUnique
	// ConstraintIndex is a non-unique secondary index declared inline
	// (CREATE TABLE ... INDEX name (cols), ALTER TABLE ... ADD INDEX).
	ConstraintIndex
)

// IndexElem is one key column of an index or key constraint.
type IndexElem struct {
	Column string
	Desc   bool
}

func formatIndexElems(b *strings.Builder, cols []IndexElem) {
	b.WriteByte('(')
	for i, c := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		FormatName(b, c.Column)
		if c.Desc {
			b.WriteString(" DESC")
		}
	}
	b.WriteByte(')')
}

// TableConstraint is a table-level PRIMARY KEY, UNIQUE or INDEX definition.
type TableConstraint struct {
	Name    string // optional CONSTRAINT name / index name
	Kind    ConstraintKind
	Columns []IndexElem
	Storing []string // only for ConstraintUnique / ConstraintIndex
}

func (c *TableConstraint) Format(b *strings.Builder) {
	switch c.Kind {
	case ConstraintIndex:
		b.WriteString("INDEX ")
		if c.Name != "" {
			FormatName(b, c.Name)
			b.WriteByte(' ')
		}
	default:
		if c.Name != "" {
			b.WriteString("CONSTRAINT ")
			FormatName(b, c.Name)
			b.WriteByte(' ')
		}
		if c.Kind == ConstraintPrimaryKey {
			b.WriteString("PRIMARY KEY ")
		} else {
			b.WriteString("UNIQUE ")
		}
	}
	formatIndexElems(b, c.Columns)
	if len(c.Storing) > 0 {
		b.WriteString(" STORING (")
		formatNameList(b, c.Storing)
		b.WriteByte(')')
	}
}

func (c *TableConstraint) String() string { return nodeString(c) }

func (s *CreateTable) Format(b *strings.Builder) {
	b.WriteString("CREATE TABLE ")
	if s.IfNotExists {
		b.WriteString("IF NOT EXISTS ")
	}
	s.Table.Format(b)
	b.WriteString(" (")
	for i, c := range s.Columns {
		if i > 0 {
			b.WriteString(", ")
		}
		c.Format(b)
	}
	for i, c := range s.Constraints {
		if i > 0 || len(s.Columns) > 0 {
			b.WriteString(", ")
		}
		c.Format(b)
	}
	b.WriteByte(')')
}

// DropBehavior is CASCADE / RESTRICT on DROP statements.
type DropBehavior int

const (
	DropDefault DropBehavior = iota
	DropRestrict
	DropCascade
)

func formatDropBehavior(b *strings.Builder, d DropBehavior) {
	switch d {
	case DropRestrict:
		b.WriteString(" RESTRICT")
	case DropCascade:
		b.WriteString(" CASCADE")
	}
}

// DropTable is DROP TABLE [IF EXISTS] t1, t2 [CASCADE|RESTRICT].
type DropTable struct {
	IfExists bool
	Tables   []TableName
	Behavior DropBehavior
}

func (s *DropTable) Format(b *strings.Builder) {
	b.WriteString("DROP TABLE ")
	if s.IfExists {
		b.WriteString("IF EXISTS ")
	}
	for i, t := range s.Tables {
		if i > 0 {
			b.WriteString(", ")
		}
		t.Format(b)
	}
	formatDropBehavior(b, s.Behavior)
}

// CreateIndex is CREATE [UNIQUE] INDEX [IF NOT EXISTS] [name] ON t (cols) [STORING (cols)].
type CreateIndex struct {
	Unique      bool
	IfNotExists bool
	Name        string // may be "" (the system picks a name)
	Table       TableName
	Columns     []IndexElem
	Storing     []string // also accepts INCLUDE / COVERING spellings
}

func (s *CreateIndex) Format(b *strings.Builder) {
	b.WriteString("CREATE ")
	if s.Unique {
		b.WriteString("UNIQUE ")
	}
	b.WriteString("INDEX ")
	if s.IfNotExists {
		b.WriteString("IF NOT EXISTS ")
	}
	if s.Name != "" {
		FormatName(b, s.Name)
		b.WriteByte(' ')
	}
	b.WriteString("ON ")
	s.Table.Format(b)
	b.WriteByte(' ')
	formatIndexElems(b, s.Columns)
	if len(s.Storing) > 0 {
		b.WriteString(" STORING (")
		formatNameList(b, s.Storing)
		b.WriteByte(')')
	}
}

// IndexName names an index, optionally qualified with its table using the
// CockroachDB "t@idx" syntax ("t.idx" is rejected as ambiguous with schemas).
type IndexName struct {
	Table TableName // zero value when not given
	Index string
}

func (n IndexName) Format(b *strings.Builder) {
	if n.Table.Name != "" {
		n.Table.Format(b)
		b.WriteByte('@')
	}
	FormatName(b, n.Index)
}

func (n IndexName) String() string { return nodeString(n) }

// DropIndex is DROP INDEX [IF EXISTS] [t@]idx, ... [CASCADE|RESTRICT].
type DropIndex struct {
	IfExists bool
	Indexes  []IndexName
	Behavior DropBehavior
}

func (s *DropIndex) Format(b *strings.Builder) {
	b.WriteString("DROP INDEX ")
	if s.IfExists {
		b.WriteString("IF EXISTS ")
	}
	for i, n := range s.Indexes {
		if i > 0 {
			b.WriteString(", ")
		}
		n.Format(b)
	}
	formatDropBehavior(b, s.Behavior)
}

// AlterTable is ALTER TABLE [IF EXISTS] t cmd, cmd, ...
type AlterTable struct {
	IfExists bool
	Table    TableName
	Cmds     []AlterTableCmd
}

// AlterTableCmd is one of *AlterAddColumn, *AlterDropColumn, *AlterAddConstraint.
type AlterTableCmd interface {
	Node
	alterTableCmd()
}

// AlterAddColumn is ADD [COLUMN] [IF NOT EXISTS] coldef.
type AlterAddColumn struct {
	IfNotExists bool
	Column      *ColumnDef
}

// AlterDropColumn is DROP [COLUMN] [IF EXISTS] name [CASCADE|RESTRICT].
type AlterDropColumn struct {
	IfExists bool
	Column   string
	Behavior DropBehavior
}

// AlterAddConstraint is ADD [CONSTRAINT name] UNIQUE/PRIMARY KEY (...) or
// ADD INDEX [name] (...) [STORING (...)].
type AlterAddConstraint struct {
	Constraint *TableConstraint
}

func (c *AlterAddColumn) Format(b *strings.Builder) {
	b.WriteString("ADD COLUMN ")
	if c.IfNotExists {
		b.WriteString("IF NOT EXISTS ")
	}
	c.Column.Format(b)
}

func (c *AlterDropColumn) Format(b *strings.Builder) {
	b.WriteString("DROP COLUMN ")
	if c.IfExists {
		b.WriteString("IF EXISTS ")
	}
	FormatName(b, c.Column)
	formatDropBehavior(b, c.Behavior)
}

func (c *AlterAddConstraint) Format(b *strings.Builder) {
	b.WriteString("ADD ")
	c.Constraint.Format(b)
}

func (c *AlterAddColumn) String() string     { return nodeString(c) }
func (c *AlterDropColumn) String() string    { return nodeString(c) }
func (c *AlterAddConstraint) String() string { return nodeString(c) }
func (*AlterAddColumn) alterTableCmd()       {}
func (*AlterDropColumn) alterTableCmd()      {}
func (*AlterAddConstraint) alterTableCmd()   {}

func (s *AlterTable) Format(b *strings.Builder) {
	b.WriteString("ALTER TABLE ")
	if s.IfExists {
		b.WriteString("IF EXISTS ")
	}
	s.Table.Format(b)
	for i, c := range s.Cmds {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte(' ')
		c.Format(b)
	}
}

// ---------------------------------------------------------------------------
// DML

// Insert is INSERT INTO / UPSERT INTO.
//
//	INSERT INTO t [AS alias] [(cols)] {VALUES ... | SELECT ... | DEFAULT VALUES}
//	  [ON CONFLICT [(cols)] DO NOTHING | DO UPDATE SET ... [WHERE ...]]
//	  [RETURNING ...]
//
// UPSERT INTO t ... sets Upsert (CockroachDB semantics: insert or replace on
// primary key conflict); it cannot be combined with ON CONFLICT.
type Insert struct {
	Upsert  bool
	Table   TableName
	Alias   string
	Columns []string // nil when not specified
	// Rows is the data source: a *ValuesClause, *Select or *SetOp.
	// It is nil for DEFAULT VALUES.
	Rows       SelectStatement
	OnConflict *OnConflict
	Returning  []*SelectExpr // nil when absent
}

// OnConflict is the ON CONFLICT clause of INSERT. Inside DO UPDATE, the row
// proposed for insertion is referenced as excluded.col (a ColumnRef with
// Table "excluded").
type OnConflict struct {
	Columns   []string      // conflict target; may be empty for DO NOTHING
	DoNothing bool          // DO NOTHING; otherwise DO UPDATE
	Updates   []*UpdateExpr // DO UPDATE SET ...
	Where     Expr          // DO UPDATE ... WHERE; nil when absent
}

func (s *Insert) Format(b *strings.Builder) {
	if s.Upsert {
		b.WriteString("UPSERT INTO ")
	} else {
		b.WriteString("INSERT INTO ")
	}
	s.Table.Format(b)
	if s.Alias != "" {
		b.WriteString(" AS ")
		FormatName(b, s.Alias)
	}
	if s.Columns != nil {
		b.WriteString(" (")
		formatNameList(b, s.Columns)
		b.WriteByte(')')
	}
	if s.Rows == nil {
		b.WriteString(" DEFAULT VALUES")
	} else {
		b.WriteByte(' ')
		s.Rows.Format(b)
	}
	if oc := s.OnConflict; oc != nil {
		b.WriteString(" ON CONFLICT")
		if len(oc.Columns) > 0 {
			b.WriteString(" (")
			formatNameList(b, oc.Columns)
			b.WriteByte(')')
		}
		if oc.DoNothing {
			b.WriteString(" DO NOTHING")
		} else {
			b.WriteString(" DO UPDATE SET ")
			formatUpdateExprs(b, oc.Updates)
			if oc.Where != nil {
				b.WriteString(" WHERE ")
				oc.Where.Format(b)
			}
		}
	}
	formatReturning(b, s.Returning)
}

// UpdateExpr is one assignment "col = expr" in UPDATE / ON CONFLICT DO UPDATE.
type UpdateExpr struct {
	Column string
	Expr   Expr // may be *DefaultVal
}

func formatUpdateExprs(b *strings.Builder, us []*UpdateExpr) {
	for i, u := range us {
		if i > 0 {
			b.WriteString(", ")
		}
		FormatName(b, u.Column)
		b.WriteString(" = ")
		u.Expr.Format(b)
	}
}

func formatReturning(b *strings.Builder, r []*SelectExpr) {
	if r == nil {
		return
	}
	b.WriteString(" RETURNING ")
	formatSelectExprs(b, r)
}

// Update is UPDATE t [AS alias] SET ... [WHERE ...] [RETURNING ...].
type Update struct {
	Table     TableName
	Alias     string
	Set       []*UpdateExpr
	Where     Expr
	Returning []*SelectExpr
}

func (s *Update) Format(b *strings.Builder) {
	b.WriteString("UPDATE ")
	s.Table.Format(b)
	if s.Alias != "" {
		b.WriteString(" AS ")
		FormatName(b, s.Alias)
	}
	b.WriteString(" SET ")
	formatUpdateExprs(b, s.Set)
	if s.Where != nil {
		b.WriteString(" WHERE ")
		s.Where.Format(b)
	}
	formatReturning(b, s.Returning)
}

// Delete is DELETE FROM t [AS alias] [WHERE ...] [RETURNING ...].
type Delete struct {
	Table     TableName
	Alias     string
	Where     Expr
	Returning []*SelectExpr
}

func (s *Delete) Format(b *strings.Builder) {
	b.WriteString("DELETE FROM ")
	s.Table.Format(b)
	if s.Alias != "" {
		b.WriteString(" AS ")
		FormatName(b, s.Alias)
	}
	if s.Where != nil {
		b.WriteString(" WHERE ")
		s.Where.Format(b)
	}
	formatReturning(b, s.Returning)
}

// ---------------------------------------------------------------------------
// Queries

// Select is a SELECT query block.
type Select struct {
	Distinct bool
	Exprs    []*SelectExpr
	From     []TableExpr // comma-separated FROM items (implicit cross join); nil when absent
	Where    Expr
	GroupBy  []Expr
	Having   Expr
	OrderBy  []*OrderBy
	Limit    Expr // LIMIT n (LIMIT ALL is represented as nil)
	Offset   Expr
	Locking  LockingStrength
}

// LockingStrength is the row-locking clause of SELECT.
type LockingStrength int

const (
	LockNone      LockingStrength = iota
	LockForUpdate                 // FOR UPDATE
	LockForShare                  // FOR SHARE
)

// SelectExpr is one output column: expr [AS alias], or a star (*Star).
type SelectExpr struct {
	Expr Expr
	As   string // "" when no alias was given
}

func (e *SelectExpr) Format(b *strings.Builder) {
	e.Expr.Format(b)
	if e.As != "" {
		b.WriteString(" AS ")
		FormatName(b, e.As)
	}
}

func (e *SelectExpr) String() string { return nodeString(e) }

func formatSelectExprs(b *strings.Builder, es []*SelectExpr) {
	for i, e := range es {
		if i > 0 {
			b.WriteString(", ")
		}
		e.Format(b)
	}
}

// Direction is the ORDER BY sort direction.
type Direction int

const (
	DirDefault Direction = iota
	Asc
	Desc
)

// NullsOrder is the ORDER BY NULLS FIRST/LAST option.
type NullsOrder int

const (
	NullsDefault NullsOrder = iota
	NullsFirst
	NullsLast
)

// OrderBy is one ORDER BY item.
type OrderBy struct {
	Expr      Expr
	Direction Direction
	Nulls     NullsOrder
}

func (o *OrderBy) Format(b *strings.Builder) {
	o.Expr.Format(b)
	switch o.Direction {
	case Asc:
		b.WriteString(" ASC")
	case Desc:
		b.WriteString(" DESC")
	}
	switch o.Nulls {
	case NullsFirst:
		b.WriteString(" NULLS FIRST")
	case NullsLast:
		b.WriteString(" NULLS LAST")
	}
}

func (o *OrderBy) String() string { return nodeString(o) }

func formatOrderLimit(b *strings.Builder, order []*OrderBy, limit, offset Expr) {
	if len(order) > 0 {
		b.WriteString(" ORDER BY ")
		for i, o := range order {
			if i > 0 {
				b.WriteString(", ")
			}
			o.Format(b)
		}
	}
	if limit != nil {
		b.WriteString(" LIMIT ")
		limit.Format(b)
	}
	if offset != nil {
		b.WriteString(" OFFSET ")
		offset.Format(b)
	}
}

func (s *Select) Format(b *strings.Builder) {
	b.WriteString("SELECT ")
	if s.Distinct {
		b.WriteString("DISTINCT ")
	}
	formatSelectExprs(b, s.Exprs)
	if len(s.From) > 0 {
		b.WriteString(" FROM ")
		for i, t := range s.From {
			if i > 0 {
				b.WriteString(", ")
			}
			t.Format(b)
		}
	}
	if s.Where != nil {
		b.WriteString(" WHERE ")
		s.Where.Format(b)
	}
	if len(s.GroupBy) > 0 {
		b.WriteString(" GROUP BY ")
		formatExprList(b, s.GroupBy)
	}
	if s.Having != nil {
		b.WriteString(" HAVING ")
		s.Having.Format(b)
	}
	formatOrderLimit(b, s.OrderBy, s.Limit, s.Offset)
	switch s.Locking {
	case LockForUpdate:
		b.WriteString(" FOR UPDATE")
	case LockForShare:
		b.WriteString(" FOR SHARE")
	}
}

// ValuesClause is VALUES (row), (row), ... — usable as a statement, as the
// source of INSERT, or as a derived table.
type ValuesClause struct {
	Rows [][]Expr
}

func (s *ValuesClause) Format(b *strings.Builder) {
	b.WriteString("VALUES ")
	for i, r := range s.Rows {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('(')
		formatExprList(b, r)
		b.WriteByte(')')
	}
}

// SetOpKind is UNION / INTERSECT / EXCEPT.
type SetOpKind int

const (
	Union SetOpKind = iota + 1
	Intersect
	Except
)

// SetOp is left UNION|INTERSECT|EXCEPT [ALL] right, with optional ORDER BY /
// LIMIT / OFFSET applying to the combined result. Like Postgres, INTERSECT
// binds tighter than UNION/EXCEPT. An operand that has its own ORDER BY or
// LIMIT is printed in parentheses.
type SetOp struct {
	Op          SetOpKind
	All         bool
	Left, Right SelectStatement
	OrderBy     []*OrderBy
	Limit       Expr
	Offset      Expr
}

func (s *SetOp) Format(b *strings.Builder) {
	formatSetOperand(b, s.Left, s.Op, false)
	switch s.Op {
	case Union:
		b.WriteString(" UNION ")
	case Intersect:
		b.WriteString(" INTERSECT ")
	case Except:
		b.WriteString(" EXCEPT ")
	}
	if s.All {
		b.WriteString("ALL ")
	}
	formatSetOperand(b, s.Right, s.Op, true)
	formatOrderLimit(b, s.OrderBy, s.Limit, s.Offset)
}

func formatSetOperand(b *strings.Builder, s SelectStatement, parent SetOpKind, right bool) {
	paren := false
	switch t := s.(type) {
	case *Select:
		paren = len(t.OrderBy) > 0 || t.Limit != nil || t.Offset != nil || t.Locking != LockNone
	case *SetOp:
		paren = len(t.OrderBy) > 0 || t.Limit != nil || t.Offset != nil || right ||
			(parent == Intersect && t.Op != Intersect)
	}
	if paren {
		b.WriteByte('(')
	}
	s.Format(b)
	if paren {
		b.WriteByte(')')
	}
}

// ---------------------------------------------------------------------------
// FROM items

// AliasedTable is a base table reference: name [AS alias].
type AliasedTable struct {
	Name TableName
	As   string
}

func (t *AliasedTable) Format(b *strings.Builder) {
	t.Name.Format(b)
	if t.As != "" {
		b.WriteString(" AS ")
		FormatName(b, t.As)
	}
}

// DerivedTable is a subquery in FROM: (SELECT ...) [AS] alias [(col, ...)].
type DerivedTable struct {
	Select  SelectStatement
	As      string   // required by Postgres; optional here
	Columns []string // optional column aliases
}

func (t *DerivedTable) Format(b *strings.Builder) {
	b.WriteByte('(')
	t.Select.Format(b)
	b.WriteByte(')')
	if t.As != "" {
		b.WriteString(" AS ")
		FormatName(b, t.As)
		if len(t.Columns) > 0 {
			b.WriteString(" (")
			formatNameList(b, t.Columns)
			b.WriteByte(')')
		}
	}
}

// JoinKind is the type of a join.
type JoinKind int

const (
	JoinInner JoinKind = iota + 1 // [INNER] JOIN
	JoinLeft                      // LEFT [OUTER] JOIN
	JoinRight                     // RIGHT [OUTER] JOIN
	JoinFull                      // FULL [OUTER] JOIN
	JoinCross                     // CROSS JOIN
)

// JoinTable is left JOIN right {ON cond | USING (cols)}; NATURAL joins set
// Natural. Exactly one of On / Using / Natural is set except for CROSS joins
// which have none.
type JoinTable struct {
	Kind        JoinKind
	Natural     bool
	Left, Right TableExpr
	On          Expr
	Using       []string
}

func (t *JoinTable) Format(b *strings.Builder) {
	t.Left.Format(b)
	b.WriteByte(' ')
	if t.Natural {
		b.WriteString("NATURAL ")
	}
	switch t.Kind {
	case JoinInner:
		b.WriteString("JOIN ")
	case JoinLeft:
		b.WriteString("LEFT JOIN ")
	case JoinRight:
		b.WriteString("RIGHT JOIN ")
	case JoinFull:
		b.WriteString("FULL JOIN ")
	case JoinCross:
		b.WriteString("CROSS JOIN ")
	}
	if _, ok := t.Right.(*JoinTable); ok {
		b.WriteByte('(')
		t.Right.Format(b)
		b.WriteByte(')')
	} else {
		t.Right.Format(b)
	}
	if t.On != nil {
		b.WriteString(" ON ")
		t.On.Format(b)
	}
	if t.Using != nil {
		b.WriteString(" USING (")
		formatNameList(b, t.Using)
		b.WriteByte(')')
	}
}

func (t *AliasedTable) String() string { return nodeString(t) }
func (t *DerivedTable) String() string { return nodeString(t) }
func (t *JoinTable) String() string    { return nodeString(t) }
func (*AliasedTable) tableExprNode()   {}
func (*DerivedTable) tableExprNode()   {}
func (*JoinTable) tableExprNode()      {}

// ---------------------------------------------------------------------------
// Transactions, session, utility

// IsolationLevel of a transaction.
type IsolationLevel int

const (
	IsolationUnspecified IsolationLevel = iota
	ReadUncommitted
	ReadCommitted
	RepeatableRead
	Snapshot
	Serializable
)

var isolationNames = map[IsolationLevel]string{
	ReadUncommitted: "READ UNCOMMITTED", ReadCommitted: "READ COMMITTED",
	RepeatableRead: "REPEATABLE READ", Snapshot: "SNAPSHOT", Serializable: "SERIALIZABLE",
}

func (l IsolationLevel) String() string { return isolationNames[l] }

// AccessMode is READ ONLY / READ WRITE.
type AccessMode int

const (
	AccessUnspecified AccessMode = iota
	ReadWrite
	ReadOnly
)

// TxnModes are the options of BEGIN / START TRANSACTION / SET TRANSACTION.
type TxnModes struct {
	Isolation IsolationLevel
	Access    AccessMode
}

func (m TxnModes) format(b *strings.Builder) {
	if m.Isolation != IsolationUnspecified {
		b.WriteString(" ISOLATION LEVEL ")
		b.WriteString(m.Isolation.String())
	}
	switch m.Access {
	case ReadOnly:
		b.WriteString(" READ ONLY")
	case ReadWrite:
		b.WriteString(" READ WRITE")
	}
}

// BeginTxn is BEGIN [TRANSACTION|WORK] [modes] or START TRANSACTION [modes].
type BeginTxn struct{ Modes TxnModes }

// CommitTxn is COMMIT / END [TRANSACTION|WORK].
type CommitTxn struct{}

// RollbackTxn is ROLLBACK / ABORT [TRANSACTION|WORK].
type RollbackTxn struct{}

// SetTransaction is SET TRANSACTION modes.
type SetTransaction struct{ Modes TxnModes }

func (s *BeginTxn) Format(b *strings.Builder) {
	b.WriteString("BEGIN TRANSACTION")
	s.Modes.format(b)
}
func (*CommitTxn) Format(b *strings.Builder)   { b.WriteString("COMMIT TRANSACTION") }
func (*RollbackTxn) Format(b *strings.Builder) { b.WriteString("ROLLBACK TRANSACTION") }
func (s *SetTransaction) Format(b *strings.Builder) {
	b.WriteString("SET TRANSACTION")
	s.Modes.format(b)
}

// SetVar is SET [SESSION|LOCAL] name {=|TO} value[, ...] | DEFAULT, and
// SET TIME ZONE value (Name "timezone"). Name is lower-case; values are
// expressions (usually literals; bare words like "on" become *StrLit).
// Values is nil for DEFAULT.
type SetVar struct {
	Local  bool
	Name   string
	Values []Expr
}

func (s *SetVar) Format(b *strings.Builder) {
	b.WriteString("SET ")
	if s.Local {
		b.WriteString("LOCAL ")
	}
	FormatName(b, s.Name)
	b.WriteString(" = ")
	if s.Values == nil {
		b.WriteString("DEFAULT")
		return
	}
	formatExprList(b, s.Values)
}

// ResetVar is RESET name | RESET ALL (Name "all").
type ResetVar struct{ Name string }

func (s *ResetVar) Format(b *strings.Builder) {
	b.WriteString("RESET ")
	if s.Name == "all" {
		b.WriteString("ALL")
		return
	}
	FormatName(b, s.Name)
}

// ShowVar is SHOW name, SHOW ALL (Name "all"), SHOW TRANSACTION ISOLATION
// LEVEL (Name "transaction_isolation"), SHOW TIME ZONE (Name "timezone").
type ShowVar struct{ Name string }

func (s *ShowVar) Format(b *strings.Builder) {
	b.WriteString("SHOW ")
	if s.Name == "all" {
		b.WriteString("ALL")
		return
	}
	FormatName(b, s.Name)
}

// ShowTables is SHOW TABLES.
type ShowTables struct{}

func (*ShowTables) Format(b *strings.Builder) { b.WriteString("SHOW TABLES") }

// ShowColumns is SHOW COLUMNS FROM t.
type ShowColumns struct{ Table TableName }

func (s *ShowColumns) Format(b *strings.Builder) {
	b.WriteString("SHOW COLUMNS FROM ")
	s.Table.Format(b)
}

// Explain is EXPLAIN [ANALYZE] [VERBOSE] stmt.
type Explain struct {
	Analyze bool
	Verbose bool
	Stmt    Statement
}

func (s *Explain) Format(b *strings.Builder) {
	b.WriteString("EXPLAIN ")
	if s.Analyze {
		b.WriteString("ANALYZE ")
	}
	if s.Verbose {
		b.WriteString("VERBOSE ")
	}
	s.Stmt.Format(b)
}

// ---------------------------------------------------------------------------
// Statement boilerplate

func (s *CreateTable) String() string    { return nodeString(s) }
func (s *DropTable) String() string      { return nodeString(s) }
func (s *CreateIndex) String() string    { return nodeString(s) }
func (s *DropIndex) String() string      { return nodeString(s) }
func (s *AlterTable) String() string     { return nodeString(s) }
func (s *Insert) String() string         { return nodeString(s) }
func (s *Update) String() string         { return nodeString(s) }
func (s *Delete) String() string         { return nodeString(s) }
func (s *Select) String() string         { return nodeString(s) }
func (s *ValuesClause) String() string   { return nodeString(s) }
func (s *SetOp) String() string          { return nodeString(s) }
func (s *BeginTxn) String() string       { return nodeString(s) }
func (s *CommitTxn) String() string      { return nodeString(s) }
func (s *RollbackTxn) String() string    { return nodeString(s) }
func (s *SetTransaction) String() string { return nodeString(s) }
func (s *SetVar) String() string         { return nodeString(s) }
func (s *ResetVar) String() string       { return nodeString(s) }
func (s *ShowVar) String() string        { return nodeString(s) }
func (s *ShowTables) String() string     { return nodeString(s) }
func (s *ShowColumns) String() string    { return nodeString(s) }
func (s *Explain) String() string        { return nodeString(s) }

func (*CreateTable) StatementTag() string    { return "CREATE TABLE" }
func (*DropTable) StatementTag() string      { return "DROP TABLE" }
func (*CreateIndex) StatementTag() string    { return "CREATE INDEX" }
func (*DropIndex) StatementTag() string      { return "DROP INDEX" }
func (*AlterTable) StatementTag() string     { return "ALTER TABLE" }
func (*Update) StatementTag() string         { return "UPDATE" }
func (*Delete) StatementTag() string         { return "DELETE" }
func (*Select) StatementTag() string         { return "SELECT" }
func (*ValuesClause) StatementTag() string   { return "SELECT" }
func (*SetOp) StatementTag() string          { return "SELECT" }
func (*BeginTxn) StatementTag() string       { return "BEGIN" }
func (*CommitTxn) StatementTag() string      { return "COMMIT" }
func (*RollbackTxn) StatementTag() string    { return "ROLLBACK" }
func (*SetTransaction) StatementTag() string { return "SET" }
func (*SetVar) StatementTag() string         { return "SET" }
func (*ResetVar) StatementTag() string       { return "RESET" }
func (*ShowVar) StatementTag() string        { return "SHOW" }
func (*ShowTables) StatementTag() string     { return "SHOW" }
func (*ShowColumns) StatementTag() string    { return "SHOW" }
func (*Explain) StatementTag() string        { return "EXPLAIN" }
func (s *Insert) StatementTag() string {
	if s.Upsert {
		return "UPSERT"
	}
	return "INSERT"
}

func (*CreateTable) statementNode()    {}
func (*DropTable) statementNode()      {}
func (*CreateIndex) statementNode()    {}
func (*DropIndex) statementNode()      {}
func (*AlterTable) statementNode()     {}
func (*Insert) statementNode()         {}
func (*Update) statementNode()         {}
func (*Delete) statementNode()         {}
func (*Select) statementNode()         {}
func (*ValuesClause) statementNode()   {}
func (*SetOp) statementNode()          {}
func (*BeginTxn) statementNode()       {}
func (*CommitTxn) statementNode()      {}
func (*RollbackTxn) statementNode()    {}
func (*SetTransaction) statementNode() {}
func (*SetVar) statementNode()         {}
func (*ResetVar) statementNode()       {}
func (*ShowVar) statementNode()        {}
func (*ShowTables) statementNode()     {}
func (*ShowColumns) statementNode()    {}
func (*Explain) statementNode()        {}

func (*Select) selectStatementNode()       {}
func (*ValuesClause) selectStatementNode() {}
func (*SetOp) selectStatementNode()        {}

// ---------------------------------------------------------------------------
// Expressions

// ColumnRef is a column reference: col or table.col.
type ColumnRef struct {
	Table  string // "" when unqualified
	Column string
}

// Star is * or table.* in a select list (or count(*), see FuncExpr.Star).
type Star struct {
	Table string // "" for bare *
}

// NumLit is a numeric literal. IsFloat is true when the literal contains a
// decimal point or exponent; otherwise it is an integer literal (which may
// not fit in int64 — use Int64 to check). The parser never produces negative
// literals; "-1" is UnaryExpr{Neg, NumLit{"1"}}.
type NumLit struct {
	Text    string
	IsFloat bool
}

// Int64 parses an integer literal.
func (n *NumLit) Int64() (int64, error) { return strconv.ParseInt(n.Text, 10, 64) }

// Float64 parses the literal as a float.
func (n *NumLit) Float64() (float64, error) { return strconv.ParseFloat(n.Text, 64) }

// StrLit is a string literal ('...', E'...'); Value is the decoded contents.
type StrLit struct{ Value string }

// BoolLit is TRUE or FALSE.
type BoolLit struct{ Value bool }

// NullLit is NULL.
type NullLit struct{}

// DefaultVal is the DEFAULT keyword inside VALUES rows or UPDATE SET.
type DefaultVal struct{}

// Placeholder is $n (Index is 1-based).
type Placeholder struct{ Index int }

// UnaryOp is a prefix operator.
type UnaryOp int

const (
	OpNeg  UnaryOp = iota + 1 // -x
	OpPlus                    // +x
	OpNot                     // NOT x
)

// UnaryExpr is a prefix operator applied to an expression.
type UnaryExpr struct {
	Op   UnaryOp
	Expr Expr
}

// BinaryOp is an infix operator.
type BinaryOp int

const (
	OpOr BinaryOp = iota + 1
	OpAnd
	OpEq
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
	OpIsDistinctFrom
	OpIsNotDistinctFrom
	OpLike
	OpNotLike
	OpILike
	OpNotILike
	OpConcat // ||
	OpAdd
	OpSub
	OpMul
	OpDiv
	OpMod
	OpPow // ^
)

var binaryOpText = map[BinaryOp]string{
	OpOr: "OR", OpAnd: "AND", OpEq: "=", OpNe: "<>", OpLt: "<", OpLe: "<=", OpGt: ">", OpGe: ">=",
	OpIsDistinctFrom: "IS DISTINCT FROM", OpIsNotDistinctFrom: "IS NOT DISTINCT FROM",
	OpLike: "LIKE", OpNotLike: "NOT LIKE", OpILike: "ILIKE", OpNotILike: "NOT ILIKE",
	OpConcat: "||", OpAdd: "+", OpSub: "-", OpMul: "*", OpDiv: "/", OpMod: "%", OpPow: "^",
}

func (o BinaryOp) String() string { return binaryOpText[o] }

// IsComparison reports whether o is = <> < <= > >= or IS [NOT] DISTINCT FROM.
func (o BinaryOp) IsComparison() bool { return o >= OpEq && o <= OpIsNotDistinctFrom }

// BinaryExpr is an infix operator expression (arithmetic, comparison,
// AND/OR, LIKE/ILIKE, ||, IS [NOT] DISTINCT FROM).
type BinaryExpr struct {
	Op          BinaryOp
	Left, Right Expr
}

// IsKind is what an IS test checks for.
type IsKind int

const (
	IsNull IsKind = iota + 1
	IsTrue
	IsFalse
)

// IsExpr is x IS [NOT] NULL|TRUE|FALSE (ISNULL / NOTNULL are accepted too).
type IsExpr struct {
	Expr Expr
	Not  bool
	What IsKind
}

// BetweenExpr is x [NOT] BETWEEN low AND high.
type BetweenExpr struct {
	Expr      Expr
	Not       bool
	Low, High Expr
}

// InExpr is x [NOT] IN (list) or x [NOT] IN (subquery). Exactly one of List /
// Subquery is set.
type InExpr struct {
	Expr     Expr
	Not      bool
	List     []Expr
	Subquery SelectStatement
}

// ExistsExpr is EXISTS (subquery). NOT EXISTS is UnaryExpr{OpNot, ExistsExpr}.
type ExistsExpr struct{ Subquery SelectStatement }

// SubqueryExpr is a scalar subquery (SELECT ...) used as a value.
type SubqueryExpr struct{ Select SelectStatement }

// When is one WHEN cond THEN result arm of CASE.
type When struct {
	Cond, Result Expr
}

// CaseExpr is CASE [operand] WHEN ... THEN ... [ELSE ...] END.
// With an Operand ("simple CASE") each When.Cond is compared for equality
// with Operand; otherwise each When.Cond is a boolean condition.
type CaseExpr struct {
	Operand Expr // nil for searched CASE
	Whens   []*When
	Else    Expr // nil when absent
}

// CastSyntax records which syntax a cast was written in (formatting only;
// semantics are identical).
type CastSyntax int

const (
	CastExplicit CastSyntax = iota // CAST(x AS t)
	CastShort                      // x::t
	CastPrefix                     // t 'literal', e.g. DATE '2024-01-01' (Expr is always *StrLit)
)

// CastExpr converts Expr to Type.
type CastExpr struct {
	Expr   Expr
	Type   *Type
	Syntax CastSyntax
}

// FuncExpr is a function call name(args). Aggregates are FuncExprs too:
// count(*) has Star set and no Args; count(DISTINCT x) has Distinct set.
// Keyword-functions written without parentheses (CURRENT_TIMESTAMP,
// CURRENT_DATE, CURRENT_USER, LOCALTIMESTAMP, ...) are FuncExprs with no args.
type FuncExpr struct {
	Name     string // lower-case
	Distinct bool
	Star     bool
	Args     []Expr
}

// IsAggregate reports whether the function is one of the built-in aggregates.
func (f *FuncExpr) IsAggregate() bool { return AggregateFuncs[f.Name] }

// AggregateFuncs lists the aggregate function names the planner should treat
// as aggregates.
var AggregateFuncs = map[string]bool{
	"count": true, "sum": true, "avg": true, "min": true, "max": true,
	"bool_and": true, "bool_or": true, "every": true, "string_agg": true, "array_agg": true,
}

// keyword functions printed without parentheses when they have no args.
var bareFuncs = map[string]bool{
	"current_timestamp": true, "current_date": true, "current_time": true, "current_user": true,
	"session_user": true, "localtimestamp": true, "localtime": true, "user": true,
	"current_role": true, "current_catalog": true,
}

// IsBareFunc reports whether name is a keyword function that may be written
// without parentheses (CURRENT_TIMESTAMP etc.).
func IsBareFunc(name string) bool { return bareFuncs[name] }

// Tuple is a parenthesized row constructor (a, b, ...), e.g. in
// (a, b) IN ((1, 2), (3, 4)). It always has at least two elements, or is
// written ROW(...).
type Tuple struct{ Exprs []Expr }

// ---------------------------------------------------------------------------
// Expression formatting

// Precedence levels, lowest to highest. These mirror Postgres and are the
// levels used by the parser's precedence climbing.
const (
	precOr      = 1
	precAnd     = 2
	precNot     = 3
	precIs      = 4 // IS ..., ISNULL, NOTNULL, IS DISTINCT FROM
	precCmp     = 5 // = <> < > <= >=
	precLike    = 6 // [NOT] BETWEEN / IN / LIKE / ILIKE
	precOther   = 7 // || and other operators
	precAdd     = 8
	precMul     = 9
	precPow     = 10
	precUnary   = 11 // unary - +
	precCast    = 12 // ::
	precPrimary = 13
)

// BinaryOpPrecedence returns the binding strength of an infix operator,
// following the precedence table above (exported for the parser).
func BinaryOpPrecedence(op BinaryOp) int {
	switch op {
	case OpOr:
		return precOr
	case OpAnd:
		return precAnd
	case OpIsDistinctFrom, OpIsNotDistinctFrom:
		return precIs
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		return precCmp
	case OpLike, OpNotLike, OpILike, OpNotILike:
		return precLike
	case OpConcat:
		return precOther
	case OpAdd, OpSub:
		return precAdd
	case OpMul, OpDiv, OpMod:
		return precMul
	case OpPow:
		return precPow
	}
	return precPrimary
}

// Precedence levels exported for the parser.
const (
	PrecOr      = precOr
	PrecAnd     = precAnd
	PrecNot     = precNot
	PrecIs      = precIs
	PrecCmp     = precCmp
	PrecLike    = precLike
	PrecOther   = precOther
	PrecAdd     = precAdd
	PrecMul     = precMul
	PrecPow     = precPow
	PrecUnary   = precUnary
	PrecCast    = precCast
	PrecPrimary = precPrimary
)

func exprPrec(e Expr) int {
	switch t := e.(type) {
	case *BinaryExpr:
		return BinaryOpPrecedence(t.Op)
	case *UnaryExpr:
		if t.Op == OpNot {
			return precNot
		}
		return precUnary
	case *IsExpr:
		return precIs
	case *BetweenExpr, *InExpr:
		return precLike
	case *CastExpr:
		if t.Syntax == CastShort {
			return precCast
		}
	}
	return precPrimary
}

// formatExpr writes e, wrapping it in parentheses if its precedence is below
// min.
func formatExpr(b *strings.Builder, e Expr, min int) {
	if exprPrec(e) < min {
		b.WriteByte('(')
		e.Format(b)
		b.WriteByte(')')
		return
	}
	e.Format(b)
}

func formatExprList(b *strings.Builder, es []Expr) {
	for i, e := range es {
		if i > 0 {
			b.WriteString(", ")
		}
		e.Format(b)
	}
}

func (e *ColumnRef) Format(b *strings.Builder) {
	if e.Table != "" {
		FormatName(b, e.Table)
		b.WriteByte('.')
	}
	FormatName(b, e.Column)
}

func (e *Star) Format(b *strings.Builder) {
	if e.Table != "" {
		FormatName(b, e.Table)
		b.WriteByte('.')
	}
	b.WriteByte('*')
}

func (e *NumLit) Format(b *strings.Builder) {
	if strings.HasPrefix(e.Text, "-") { // only for hand-built nodes
		b.WriteString("(" + e.Text + ")")
		return
	}
	b.WriteString(e.Text)
}

// QuoteString renders s as a standard SQL string literal ('...' with ”).
func QuoteString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func (e *StrLit) Format(b *strings.Builder) { b.WriteString(QuoteString(e.Value)) }

func (e *BoolLit) Format(b *strings.Builder) {
	if e.Value {
		b.WriteString("TRUE")
	} else {
		b.WriteString("FALSE")
	}
}

func (*NullLit) Format(b *strings.Builder)    { b.WriteString("NULL") }
func (*DefaultVal) Format(b *strings.Builder) { b.WriteString("DEFAULT") }
func (e *Placeholder) Format(b *strings.Builder) {
	b.WriteString("$" + strconv.Itoa(e.Index))
}

func (e *UnaryExpr) Format(b *strings.Builder) {
	switch e.Op {
	case OpNot:
		b.WriteString("NOT ")
		formatExpr(b, e.Expr, precNot)
	case OpNeg, OpPlus:
		if e.Op == OpNeg {
			b.WriteByte('-')
		} else {
			b.WriteByte('+')
		}
		// Require strictly higher precedence so "- -x" never prints as "--x"
		// (a comment).
		formatExpr(b, e.Expr, precUnary+1)
	}
}

func (e *BinaryExpr) Format(b *strings.Builder) {
	p := BinaryOpPrecedence(e.Op)
	formatExpr(b, e.Left, p)
	b.WriteByte(' ')
	b.WriteString(e.Op.String())
	b.WriteByte(' ')
	formatExpr(b, e.Right, p+1)
}

func (e *IsExpr) Format(b *strings.Builder) {
	formatExpr(b, e.Expr, precIs)
	b.WriteString(" IS ")
	if e.Not {
		b.WriteString("NOT ")
	}
	switch e.What {
	case IsNull:
		b.WriteString("NULL")
	case IsTrue:
		b.WriteString("TRUE")
	case IsFalse:
		b.WriteString("FALSE")
	}
}

func (e *BetweenExpr) Format(b *strings.Builder) {
	formatExpr(b, e.Expr, precLike+1)
	if e.Not {
		b.WriteString(" NOT")
	}
	b.WriteString(" BETWEEN ")
	formatExpr(b, e.Low, precLike+1)
	b.WriteString(" AND ")
	formatExpr(b, e.High, precLike+1)
}

func (e *InExpr) Format(b *strings.Builder) {
	formatExpr(b, e.Expr, precLike+1)
	if e.Not {
		b.WriteString(" NOT")
	}
	b.WriteString(" IN (")
	if e.Subquery != nil {
		e.Subquery.Format(b)
	} else {
		formatExprList(b, e.List)
	}
	b.WriteByte(')')
}

func (e *ExistsExpr) Format(b *strings.Builder) {
	b.WriteString("EXISTS (")
	e.Subquery.Format(b)
	b.WriteByte(')')
}

func (e *SubqueryExpr) Format(b *strings.Builder) {
	b.WriteByte('(')
	e.Select.Format(b)
	b.WriteByte(')')
}

func (e *CaseExpr) Format(b *strings.Builder) {
	b.WriteString("CASE")
	if e.Operand != nil {
		b.WriteByte(' ')
		e.Operand.Format(b)
	}
	for _, w := range e.Whens {
		b.WriteString(" WHEN ")
		w.Cond.Format(b)
		b.WriteString(" THEN ")
		w.Result.Format(b)
	}
	if e.Else != nil {
		b.WriteString(" ELSE ")
		e.Else.Format(b)
	}
	b.WriteString(" END")
}

func (e *CastExpr) Format(b *strings.Builder) {
	switch e.Syntax {
	case CastShort:
		formatExpr(b, e.Expr, precCast)
		b.WriteString("::")
		e.Type.Format(b)
	case CastPrefix:
		if s, ok := e.Expr.(*StrLit); ok {
			e.Type.Format(b)
			b.WriteByte(' ')
			s.Format(b)
			return
		}
		fallthrough
	default:
		b.WriteString("CAST(")
		e.Expr.Format(b)
		b.WriteString(" AS ")
		e.Type.Format(b)
		b.WriteByte(')')
	}
}

func (e *FuncExpr) Format(b *strings.Builder) {
	if len(e.Args) == 0 && !e.Star && !e.Distinct && bareFuncs[e.Name] {
		b.WriteString(strings.ToUpper(e.Name))
		return
	}
	FormatName(b, e.Name)
	b.WriteByte('(')
	if e.Distinct {
		b.WriteString("DISTINCT ")
	}
	if e.Star {
		b.WriteByte('*')
	}
	formatExprList(b, e.Args)
	b.WriteByte(')')
}

func (e *Tuple) Format(b *strings.Builder) {
	if len(e.Exprs) < 2 {
		b.WriteString("ROW")
	}
	b.WriteByte('(')
	formatExprList(b, e.Exprs)
	b.WriteByte(')')
}

func (e *ColumnRef) String() string    { return nodeString(e) }
func (e *Star) String() string         { return nodeString(e) }
func (e *NumLit) String() string       { return nodeString(e) }
func (e *StrLit) String() string       { return nodeString(e) }
func (e *BoolLit) String() string      { return nodeString(e) }
func (e *NullLit) String() string      { return nodeString(e) }
func (e *DefaultVal) String() string   { return nodeString(e) }
func (e *Placeholder) String() string  { return nodeString(e) }
func (e *UnaryExpr) String() string    { return nodeString(e) }
func (e *BinaryExpr) String() string   { return nodeString(e) }
func (e *IsExpr) String() string       { return nodeString(e) }
func (e *BetweenExpr) String() string  { return nodeString(e) }
func (e *InExpr) String() string       { return nodeString(e) }
func (e *ExistsExpr) String() string   { return nodeString(e) }
func (e *SubqueryExpr) String() string { return nodeString(e) }
func (e *CaseExpr) String() string     { return nodeString(e) }
func (e *CastExpr) String() string     { return nodeString(e) }
func (e *FuncExpr) String() string     { return nodeString(e) }
func (e *Tuple) String() string        { return nodeString(e) }

func (*ColumnRef) exprNode()    {}
func (*Star) exprNode()         {}
func (*NumLit) exprNode()       {}
func (*StrLit) exprNode()       {}
func (*BoolLit) exprNode()      {}
func (*NullLit) exprNode()      {}
func (*DefaultVal) exprNode()   {}
func (*Placeholder) exprNode()  {}
func (*UnaryExpr) exprNode()    {}
func (*BinaryExpr) exprNode()   {}
func (*IsExpr) exprNode()       {}
func (*BetweenExpr) exprNode()  {}
func (*InExpr) exprNode()       {}
func (*ExistsExpr) exprNode()   {}
func (*SubqueryExpr) exprNode() {}
func (*CaseExpr) exprNode()     {}
func (*CastExpr) exprNode()     {}
func (*FuncExpr) exprNode()     {}
func (*Tuple) exprNode()        {}

// ---------------------------------------------------------------------------
// Walking

// WalkExpr calls fn for e and, if fn returns true, recursively for each child
// expression. Subqueries are opaque: fn sees the *SubqueryExpr, *ExistsExpr
// or *InExpr node but WalkExpr does not descend into the nested query. It is
// a convenience for planner passes such as collecting placeholders or column
// references.
func WalkExpr(e Expr, fn func(Expr) bool) {
	if e == nil || !fn(e) {
		return
	}
	switch t := e.(type) {
	case *UnaryExpr:
		WalkExpr(t.Expr, fn)
	case *BinaryExpr:
		WalkExpr(t.Left, fn)
		WalkExpr(t.Right, fn)
	case *IsExpr:
		WalkExpr(t.Expr, fn)
	case *BetweenExpr:
		WalkExpr(t.Expr, fn)
		WalkExpr(t.Low, fn)
		WalkExpr(t.High, fn)
	case *InExpr:
		WalkExpr(t.Expr, fn)
		for _, x := range t.List {
			WalkExpr(x, fn)
		}
	case *CaseExpr:
		WalkExpr(t.Operand, fn)
		for _, w := range t.Whens {
			WalkExpr(w.Cond, fn)
			WalkExpr(w.Result, fn)
		}
		WalkExpr(t.Else, fn)
	case *CastExpr:
		WalkExpr(t.Expr, fn)
	case *FuncExpr:
		for _, x := range t.Args {
			WalkExpr(x, fn)
		}
	case *Tuple:
		for _, x := range t.Exprs {
			WalkExpr(x, fn)
		}
	}
}

// Analyze is ANALYZE table / CREATE STATISTICS name FROM table: collect
// table statistics for the optimizer.
type Analyze struct{ Table TableName }

func (s *Analyze) Format(b *strings.Builder) {
	b.WriteString("ANALYZE ")
	s.Table.Format(b)
}
func (s *Analyze) String() string     { return nodeString(s) }
func (*Analyze) StatementTag() string { return "ANALYZE" }
func (*Analyze) statementNode()       {}
