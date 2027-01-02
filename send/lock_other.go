//go:build !unix

package send

import (
	"errors"
	"os"
)

func lock(string) (*os.File, error) {
	return nil, errors.New("send: this system has no lock that this package knows")
}
