// Package errdesc renders an error for a log line or a span. PostgreSQL error
// text can quote the very values a statement carried (operator names, notes,
// source payloads), so a database error is reduced to its SQLSTATE.
package errdesc

import "errors"

// sqlState is implemented by *pgconn.PgError; declared here so no adapter has
// to import the driver to recognise one.
type sqlState interface {
	error
	SQLState() string
}

// Describe returns err's text, or only the SQLSTATE when a database error is
// anywhere in its chain ("" for nil). It does not strip CR/LF: callers that
// log the result still sanitise it.
func Describe(err error) string {
	if err == nil {
		return ""
	}
	var state sqlState
	if errors.As(err, &state) {
		return "database error (SQLSTATE " + state.SQLState() + ")"
	}
	return err.Error()
}
