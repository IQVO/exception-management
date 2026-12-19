package kafka

import "errors"

// IsPoison reports whether err carries the dead-letter (poison) classification, for the external fuzz tests.
func IsPoison(err error) bool {
	var poison *deadLetterError
	return errors.As(err, &poison)
}
