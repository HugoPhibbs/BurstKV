package utils

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func ClaimFreePort(t testing.TB) int {
	t.Helper()
	l, err := net.Listen("tcp", ":0") // ":0" = any interface, OS picks the port
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}