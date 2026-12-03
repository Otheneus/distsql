// Package pgerr defines the error type the SQL layer returns so that pgwire
// can report a Postgres SQLSTATE code to clients. It has no dependencies so
// any package (parser, planner, executor, kv adapters) can import it.
//
// pgwire maps errors to ErrorResponse messages as follows:
//   - *pgerr.Error (found with errors.As): all fields are used.
//   - any other error with a `SQLState() string` method (e.g. *parser.Error):
//     that code; `Position() int` is used too if present.
//   - anything else: XX000 internal_error with err.Error() as the message.
package pgerr

import (
	"errors"
	"fmt"
)

// Error is a SQL error with a Postgres SQLSTATE code.
type Error struct {
	Code     string // five-character SQLSTATE, e.g. SerializationFailure
	Severity string // "ERROR" (default when empty), "FATAL", "PANIC"
	Message  string
	Detail   string // optional
	Hint     string // optional
	Position int    // optional 1-based character position in the query
	// Constraint / Table / Column are optional and sent as ErrorResponse
	// fields n / t / c (drivers expose them, e.g. pgconn.PgError.ConstraintName).
	Constraint, Table, Column string
	// Cause is an optional wrapped error (returned by Unwrap).
	Cause error
}

func (e *Error) Error() string {
	return e.Message
}

// SQLState returns e.Code.
func (e *Error) SQLState() string { return e.Code }

func (e *Error) Unwrap() error { return e.Cause }

// New returns an Error with the given code and formatted message.
func New(code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Wrap returns an Error with the given code whose message is msg: err.
func Wrap(err error, code, msg string) *Error {
	m := err.Error()
	if msg != "" {
		m = msg + ": " + m
	}
	return &Error{Code: code, Message: m, Cause: err}
}

// WithDetail sets Detail and returns e.
func (e *Error) WithDetail(format string, args ...any) *Error {
	e.Detail = fmt.Sprintf(format, args...)
	return e
}

// WithHint sets Hint and returns e.
func (e *Error) WithHint(format string, args ...any) *Error {
	e.Hint = fmt.Sprintf(format, args...)
	return e
}

// CodeOf returns the SQLSTATE of err (see package doc), or "" if err is nil.
func CodeOf(err error) string {
	if err == nil {
		return ""
	}
	var pe *Error
	if errors.As(err, &pe) {
		return pe.Code
	}
	var s interface{ SQLState() string }
	if errors.As(err, &s) {
		return s.SQLState()
	}
	return InternalError
}

// IsRetryable reports whether the client should retry the transaction
// (serialization failure or deadlock).
func IsRetryable(err error) bool {
	c := CodeOf(err)
	return c == SerializationFailure || c == DeadlockDetected
}

// Common SQLSTATE codes (https://www.postgresql.org/docs/current/errcodes-appendix.html).
const (
	SuccessfulCompletion = "00000"

	// Class 08 — connection exception
	ProtocolViolation = "08P01"

	// Class 0A — feature not supported
	FeatureNotSupported = "0A000"

	// Class 21/22 — cardinality / data exception
	CardinalityViolation        = "21000"
	DataException               = "22000"
	StringDataRightTruncation   = "22001"
	NumericValueOutOfRange      = "22003"
	InvalidDatetimeFormat       = "22007"
	DatetimeFieldOverflow       = "22008"
	DivisionByZero              = "22012"
	InvalidParameterValue       = "22023"
	InvalidTextRepresentation   = "22P02"
	InvalidBinaryRepresentation = "22P03"

	// Class 23 — integrity constraint violation
	IntegrityConstraintViolation = "23000"
	NotNullViolation             = "23502"
	ForeignKeyViolation          = "23503"
	UniqueViolation              = "23505"
	CheckViolation               = "23514"

	// Class 25 — invalid transaction state
	InvalidTransactionState = "25000"
	ActiveSQLTransaction    = "25001"
	NoActiveSQLTransaction  = "25P01"
	InFailedSQLTransaction  = "25P02"
	ReadOnlySQLTransaction  = "25006"

	// Class 26 — invalid SQL statement name (unknown prepared statement)
	InvalidSQLStatementName = "26000"

	// Class 28 — invalid authorization specification
	InvalidAuthorizationSpecification = "28000"
	InvalidPassword                   = "28P01"

	// Class 34 — invalid cursor name (unknown portal)
	InvalidCursorName = "34000"

	// Class 3D — invalid catalog name (unknown database)
	InvalidCatalogName = "3D000"

	// Class 40 — transaction rollback
	TransactionRollback  = "40000"
	SerializationFailure = "40001"
	DeadlockDetected     = "40P01"

	// Class 42 — syntax error or access rule violation
	SyntaxError                = "42601"
	InsufficientPrivilege      = "42501"
	UndefinedColumn            = "42703"
	UndefinedFunction          = "42883"
	UndefinedTable             = "42P01"
	UndefinedParameter         = "42P02"
	UndefinedObject            = "42704"
	DuplicateColumn            = "42701"
	DuplicateTable             = "42P07"
	DuplicateObject            = "42710"
	DuplicatePreparedStatement = "42P05"
	DuplicateCursor            = "42P03"
	AmbiguousColumn            = "42702"
	GroupingError              = "42803"
	DatatypeMismatch           = "42804"
	WrongObjectType            = "42809"
	InvalidColumnDefinition    = "42611"
	InvalidTableDefinition     = "42P16"
	IndeterminateDatatype      = "42P18"
	InvalidName                = "42602"
	UndefinedPreparedStatement = InvalidSQLStatementName

	// Class 53/54/57 — resources, limits, operator intervention
	OutOfMemory          = "53200"
	ProgramLimitExceeded = "54000"
	QueryCanceled        = "57014"
	AdminShutdown        = "57P01"

	// Class 58 / XX — system / internal
	IOError       = "58030"
	InternalError = "XX000"
)
