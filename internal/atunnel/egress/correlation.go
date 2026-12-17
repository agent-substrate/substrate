// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package egress

import (
	"net"
	"net/netip"
	"strconv"

	"go.ate.dev/substrate/internal/atunnel/fakeip"
)

// namedDestination resolves a fake "ip:port" destination to "hostname:port"
// and reports whether address is in the fake range.
//
// Callers pass an "ip:port" from originalDestination. Non-fake or unparseable
// inputs are returned unchanged with false for the dialer to handle; a fake
// address with no recorded name is returned unchanged with true so the gateway
// falls back to SNI or Host.
func namedDestination(names *fakeip.Map, address string) (string, bool) {
	addrPort, err := netip.ParseAddrPort(address)
	if err != nil || !names.Contains(addrPort.Addr()) {
		return address, false
	}
	name, ok := names.Name(addrPort.Addr())
	if !ok {
		return address, true
	}
	return net.JoinHostPort(name, strconv.Itoa(int(addrPort.Port()))), true
}
