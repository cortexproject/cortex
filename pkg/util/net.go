package util

import (
	"fmt"
	"net"
	"slices"
	"strings"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"

	util_log "github.com/cortexproject/cortex/pkg/util/log"
)

// DefaultInterfaceNames is the default ordered list of network interface names
// checked when no explicit interface names are configured.
var DefaultInterfaceNames = []string{"eth0", "en0"}

type netInterface struct {
	name  string
	flags net.Flags
	addrs func() ([]net.Addr, error)
}

// GetFirstAddressOf returns the first IPv4 address of the supplied interface names, omitting any 169.254.x.x automatic private IPs if possible.
// If names matches DefaultInterfaceNames and no address is found, it falls back to the first private IPv4 address on any interface that is up.
func GetFirstAddressOf(names []string) (string, error) {
	return GetFirstAddressOfWithLogger(names, util_log.Logger)
}

// GetFirstAddressOfWithLogger returns the first IPv4 address of the supplied interface names, omitting any 169.254.x.x automatic private IPs if possible.
// If names matches DefaultInterfaceNames and no address is found, it falls back to the first private IPv4 address on any interface that is up, logging the selected interface and address.
func GetFirstAddressOfWithLogger(names []string, logger log.Logger) (string, error) {
	byName := func(name string) ([]net.Addr, error) {
		inf, err := net.InterfaceByName(name)
		if err != nil {
			return nil, err
		}
		return inf.Addrs()
	}
	listIfaces := func() ([]netInterface, error) {
		infs, err := net.Interfaces()
		if err != nil {
			return nil, err
		}
		out := make([]netInterface, len(infs))
		for i, inf := range infs {
			infCopy := inf
			out[i] = netInterface{
				name:  infCopy.Name,
				flags: infCopy.Flags,
				addrs: infCopy.Addrs,
			}
		}
		return out, nil
	}
	return getFirstAddressOf(names, logger, byName, listIfaces)
}

func getFirstAddressOf(
	names []string,
	logger log.Logger,
	byName func(string) ([]net.Addr, error),
	listIfaces func() ([]netInterface, error),
) (string, error) {
	var ipAddr string
	for _, name := range names {
		addrs, err := byName(name)
		if err != nil {
			level.Warn(logger).Log("msg", "error getting interface", "inf", name, "err", err)
			continue
		}
		if len(addrs) <= 0 {
			level.Warn(logger).Log("msg", "no addresses found for interface", "inf", name)
			continue
		}
		if ip := filterIPs(addrs); ip != "" {
			ipAddr = ip
		}
		if strings.HasPrefix(ipAddr, `169.254.`) || ipAddr == "" {
			continue
		}
		return ipAddr, nil
	}
	if ipAddr == "" && slices.Equal(names, DefaultInterfaceNames) {
		if infName, fallbackIP := firstPrivateIPv4(logger, listIfaces); fallbackIP != "" {
			level.Info(logger).Log("msg", "falling back to private IPv4 address", "inf", infName, "address", fallbackIP)
			return fallbackIP, nil
		}
	}
	if ipAddr == "" {
		return "", fmt.Errorf("no address found for %s", names)
	}
	if strings.HasPrefix(ipAddr, `169.254.`) {
		level.Warn(logger).Log("msg", "using automatic private ip", "address", ipAddr)
	}
	return ipAddr, nil
}

func firstPrivateIPv4(logger log.Logger, listIfaces func() ([]netInterface, error)) (string, string) {
	infs, err := listIfaces()
	if err != nil {
		level.Warn(logger).Log("msg", "error listing interfaces for fallback", "err", err)
		return "", ""
	}
	for _, inf := range infs {
		if inf.flags&net.FlagUp == 0 || inf.flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := inf.addrs()
		if err != nil {
			level.Warn(logger).Log("msg", "error getting addresses for interface", "inf", inf.name, "err", err)
			continue
		}
		for _, addr := range addrs {
			if v, ok := addr.(*net.IPNet); ok {
				if ip := v.IP.To4(); ip != nil && ip.IsPrivate() {
					return inf.name, ip.String()
				}
			}
		}
	}
	return "", ""
}

// filterIPs attempts to return the first non automatic private IP (APIPA / 169.254.x.x) if possible, only returning APIPA if available and no other valid IP is found.
func filterIPs(addrs []net.Addr) string {
	var ipAddr string
	for _, addr := range addrs {
		if v, ok := addr.(*net.IPNet); ok {
			if ip := v.IP.To4(); ip != nil {
				ipAddr = v.IP.String()
				if !strings.HasPrefix(ipAddr, `169.254.`) {
					return ipAddr
				}
			}
		}
	}
	return ipAddr
}
