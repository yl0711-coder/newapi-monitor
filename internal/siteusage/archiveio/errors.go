package archiveio

import (
	"errors"

	"github.com/aws/smithy-go"
)

// SDK messages can contain request metadata; expose only allowlisted classes.
func apiCode(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}
