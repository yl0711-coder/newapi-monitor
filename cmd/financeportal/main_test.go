//go:build linux || darwin

package main

import (
	"io"
	"testing"
)

func TestPortalRejectsIncompleteStartupWithoutOpeningNetwork(t *testing.T) {
	for _, args := range [][]string{nil, {"unexpected"}, {"-server-uid", "01"}, {"-server-uid", "1", "-socket-gid", "2"}, {"-server-uid", "1", "-socket-gid", "2", "-tls-cert", "only-cert"}, {"-server-uid", "1", "-socket-gid", "2", "-trusted-proxies", "0.0.0.0/0"}, {"-server-uid", "1", "-socket-gid", "2", "-trusted-proxies", "bad"}} {
		t.Run(testName(args), func(t *testing.T) {
			if e := run(args, io.Discard); e == nil {
				t.Fatal("unconfigured portal started")
			}
		})
	}
}
func testName(args []string) string {
	if len(args) == 0 {
		return "empty"
	}
	name := ""
	for _, s := range args {
		name += s + " "
	}
	return name
}
