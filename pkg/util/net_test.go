package util

import (
	"bytes"
	"errors"
	"net"
	"testing"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"
)

func ipNetAddr(ip string) net.Addr {
	parsed := net.ParseIP(ip)
	return &net.IPNet{IP: parsed, Mask: net.CIDRMask(24, 32)}
}

func TestGetFirstAddressOf(t *testing.T) {
	t.Run("uses listed interface when present without fallback", func(t *testing.T) {
		var buf bytes.Buffer
		logger := log.NewLogfmtLogger(&buf)
		byName := func(name string) ([]net.Addr, error) {
			if name == "en0" {
				return []net.Addr{ipNetAddr("10.1.2.3")}, nil
			}
			return nil, errors.New("no such network interface")
		}
		listCalled := false
		listIfaces := func() ([]netInterface, error) {
			listCalled = true
			return nil, nil
		}

		addr, err := getFirstAddressOf(DefaultInterfaceNames, logger, byName, listIfaces)
		require.NoError(t, err)
		require.Equal(t, "10.1.2.3", addr)
		require.False(t, listCalled)
	})

	t.Run("falls back to first private IPv4 of up non-loopback interface for default list", func(t *testing.T) {
		var buf bytes.Buffer
		logger := log.NewLogfmtLogger(&buf)
		byName := func(string) ([]net.Addr, error) {
			return nil, errors.New("no such network interface")
		}
		listIfaces := func() ([]netInterface, error) {
			return []netInterface{
				{
					name:  "lo",
					flags: net.FlagUp | net.FlagLoopback,
					addrs: func() ([]net.Addr, error) { return []net.Addr{ipNetAddr("127.0.0.1")}, nil },
				},
				{
					name:  "ens5",
					flags: 0, // down
					addrs: func() ([]net.Addr, error) { return []net.Addr{ipNetAddr("10.0.0.1")}, nil },
				},
				{
					name:  "eth1",
					flags: net.FlagUp,
					addrs: func() ([]net.Addr, error) {
						return []net.Addr{ipNetAddr("8.8.8.8"), ipNetAddr("169.254.1.2")}, nil
					},
				},
				{
					name:  "wlp3s0",
					flags: net.FlagUp,
					addrs: func() ([]net.Addr, error) { return []net.Addr{ipNetAddr("192.168.1.50")}, nil },
				},
			}, nil
		}

		addr, err := getFirstAddressOf(DefaultInterfaceNames, logger, byName, listIfaces)
		require.NoError(t, err)
		require.Equal(t, "192.168.1.50", addr)
		require.Contains(t, buf.String(), "inf=wlp3s0")
		require.Contains(t, buf.String(), "address=192.168.1.50")
	})

	t.Run("does not fall back when user specifies custom interface names", func(t *testing.T) {
		var buf bytes.Buffer
		logger := log.NewLogfmtLogger(&buf)
		byName := func(string) ([]net.Addr, error) {
			return nil, errors.New("no such network interface")
		}
		listCalled := false
		listIfaces := func() ([]netInterface, error) {
			listCalled = true
			return []netInterface{
				{
					name:  "wlp3s0",
					flags: net.FlagUp,
					addrs: func() ([]net.Addr, error) { return []net.Addr{ipNetAddr("192.168.1.50")}, nil },
				},
			}, nil
		}

		addr, err := getFirstAddressOf([]string{"eth99"}, logger, byName, listIfaces)
		require.Error(t, err)
		require.Empty(t, addr)
		require.False(t, listCalled)
	})

	t.Run("returns error when default list misses and no up interface has private IPv4", func(t *testing.T) {
		var buf bytes.Buffer
		logger := log.NewLogfmtLogger(&buf)
		byName := func(string) ([]net.Addr, error) {
			return nil, errors.New("no such network interface")
		}
		listIfaces := func() ([]netInterface, error) {
			return []netInterface{
				{
					name:  "eth1",
					flags: net.FlagUp,
					addrs: func() ([]net.Addr, error) { return []net.Addr{ipNetAddr("8.8.8.8")}, nil },
				},
			}, nil
		}

		addr, err := getFirstAddressOf(DefaultInterfaceNames, logger, byName, listIfaces)
		require.Error(t, err)
		require.Empty(t, addr)
	})
}
