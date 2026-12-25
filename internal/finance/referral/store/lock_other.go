//go:build !unix

package store

import "os"

func privateFile(string, int) (*os.File, error) { return nil, ErrUnsupported }
func lockWriter(string) (*os.File, error)       { return nil, ErrUnsupported }
