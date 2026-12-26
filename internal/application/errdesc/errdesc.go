// Package errdesc renders an error for a log line or a span. PostgreSQL error
// text can quote the very values a statement carried (operator names, notes,
// source payloads), so a database error is reduced to its SQLSTATE.
package errdesc

import (
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// sqlState is implemented by *pgconn.PgError; declared here so no adapter has
// to import the driver to recognise one.
type sqlState interface {
	error
	SQLState() string
}

// Describe returns err's text, or only the SQLSTATE when a database error is
// anywhere in its chain ("" for nil). Decode, timestamp and number errors lose
// the value they quote, and a request URL loses its query and userinfo. It does not strip CR/LF: callers that
// log the result still sanitise it.
func Describe(err error) string {
	if err == nil {
		return ""
	}
	var state sqlState
	if errors.As(err, &state) {
		return "database error (SQLSTATE " + state.SQLState() + ")"
	}
	msg := err.Error()
	replace := func(cause error, desc string) { msg = strings.ReplaceAll(msg, cause.Error(), desc) }
	var syntaxErr *json.SyntaxError
	if errors.As(err, &syntaxErr) {
		replace(syntaxErr, "invalid JSON at offset "+strconv.FormatInt(syntaxErr.Offset, 10))
	}
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		replace(typeErr, "wrong JSON type for field "+strconv.Quote(typeErr.Field))
	}
	var timeErr *time.ParseError
	if errors.As(err, &timeErr) {
		replace(timeErr, "invalid timestamp")
	}
	var numErr *strconv.NumError
	if errors.As(err, &numErr) {
		replace(numErr, "invalid number: "+numErr.Err.Error())
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		msg = strings.ReplaceAll(msg, strconv.Quote(urlErr.URL), strconv.Quote(bareURL(urlErr.URL)))
	}
	return msg
}

// bareURL is raw without its query, fragment and userinfo.
func bareURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "redacted"
	}
	u.RawQuery, u.Fragment, u.User = "", "", nil
	return u.String()
}

var lineBreaks = strings.NewReplacer("\r", "", "\n", "")

// Log is Describe on one line, for a log attribute: CR and LF are removed so an
// error's text cannot start a forged log line.
func Log(err error) string { return lineBreaks.Replace(Describe(err)) }
