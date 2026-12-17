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

package fakeip

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"

	"go.ate.dev/substrate/internal/egresspolicy"
)

// fileName is the snapshot file a map is saved in.
const fileName = "dns-fake-addresses.json"

// fileVersion is the format of the snapshot file. Load rejects a version it
// does not know.
const fileVersion = 1

// savedMap is the content of the snapshot file.
type savedMap struct {
	Version int       `json:"version"`
	Pool    savedPool `json:"pool"`
	Pool6   savedPool `json:"pool6"`
	// Names go from the one used longest ago to the one used last.
	Names []savedName `json:"names"`
}

type savedPool struct {
	Prefix    netip.Prefix `json:"prefix"`
	Start     netip.Addr   `json:"start"`
	Next      netip.Addr   `json:"next"`
	Exhausted bool         `json:"exhausted,omitempty"`
}

type savedName struct {
	Name     string     `json:"name"`
	Address  netip.Addr `json:"address,omitzero"`
	Address6 netip.Addr `json:"address6,omitzero"`
}

func savePool(p pool) savedPool {
	return savedPool{
		Prefix:    p.prefix,
		Start:     p.start,
		Next:      p.next,
		Exhausted: p.exhausted,
	}
}

// Save writes the map into dir and returns the name of the file. A nil map, or
// one that never gave out an address, writes nothing and returns "".
func (m *Map) Save(dir string) (string, error) {
	if m == nil {
		return "", nil
	}
	m.mu.Lock()
	content := savedMap{
		Version: fileVersion,
		Pool:    savePool(m.pool4),
		Pool6:   savePool(m.pool6),
		Names:   make([]savedName, 0, m.recent.Len()),
	}
	for element := m.recent.Back(); element != nil; element = element.Prev() {
		e := element.Value.(*entry)
		content.Names = append(content.Names, savedName{
			Name:     e.name,
			Address:  e.addr4,
			Address6: e.addr6,
		})
	}
	m.mu.Unlock()
	if len(content.Names) == 0 {
		return "", nil
	}

	data, err := json.Marshal(content)
	if err != nil {
		return "", fmt.Errorf("fakeip: encoding the map: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, fileName), data, 0o600); err != nil {
		return "", fmt.Errorf("fakeip: saving the map: %w", err)
	}
	return fileName, nil
}

// Load returns the map saved in dir, logging to log, or nil if dir holds none.
func Load(dir string, log *slog.Logger) (*Map, error) {
	data, err := os.ReadFile(filepath.Join(dir, fileName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("fakeip: reading the saved map: %w", err)
	}
	return decodeMap(data, log)
}

// decodeMap parses and validates a saved map from JSON.
func decodeMap(data []byte, log *slog.Logger) (*Map, error) {
	var content savedMap
	if err := json.Unmarshal(data, &content); err != nil {
		return nil, fmt.Errorf("fakeip: decoding the saved map: %w", err)
	}
	if content.Version != fileVersion {
		return nil, fmt.Errorf("fakeip: the saved map has version %d, this worker reads version %d", content.Version, fileVersion)
	}
	pool4, err := restorePool(content.Pool, defaultPrefix, "IPv4")
	if err != nil {
		return nil, err
	}
	pool6, err := restorePool(content.Pool6, defaultPrefix6, "IPv6")
	if err != nil {
		return nil, err
	}

	m := newMap(log, capacity, pool4, pool6)
	// A map saved with a larger capacity keeps its most recently used names.
	names := content.Names[max(0, len(content.Names)-m.capacity):]
	for _, saved := range names {
		// The name ends up in a CONNECT request, so it has to be a hostname.
		if name, ok := egresspolicy.NormalizeHostname(saved.Name); !ok || name != saved.Name {
			if log != nil {
				log.Warn("Skipping invalid hostname in saved fake DNS address map",
					slog.String("name", saved.Name))
			}
			continue
		}
		if !saved.Address.IsValid() && !saved.Address6.IsValid() {
			return nil, fmt.Errorf("fakeip: the saved map holds %q with no fake address", saved.Name)
		}
		if saved.Address.IsValid() {
			if !m.pool4.usable(saved.Address) {
				return nil, fmt.Errorf("fakeip: the saved map holds %s, which is not a fake IPv4 address", saved.Address)
			}
			if !m.pool4.wasAllocated(saved.Address) {
				return nil, fmt.Errorf("fakeip: the saved map holds %s, which it has not given out yet", saved.Address)
			}
			if _, ok := m.byAddr[saved.Address]; ok {
				return nil, fmt.Errorf("fakeip: the saved map holds %s twice", saved.Address)
			}
		}
		if saved.Address6.IsValid() {
			if !m.pool6.usable(saved.Address6) {
				return nil, fmt.Errorf("fakeip: the saved map holds %s, which is not a fake IPv6 address", saved.Address6)
			}
			if !m.pool6.wasAllocated(saved.Address6) {
				return nil, fmt.Errorf("fakeip: the saved map holds %s, which it has not given out yet", saved.Address6)
			}
			if _, ok := m.byAddr[saved.Address6]; ok {
				return nil, fmt.Errorf("fakeip: the saved map holds %s twice", saved.Address6)
			}
		}
		if _, ok := m.byName[saved.Name]; ok {
			return nil, fmt.Errorf("fakeip: the saved map holds %q twice", saved.Name)
		}
		m.add(&entry{name: saved.Name, addr4: saved.Address, addr6: saved.Address6})
	}
	return m, nil
}

func restorePool(saved savedPool, want netip.Prefix, family string) (pool, error) {
	if saved.Prefix != want {
		return pool{}, fmt.Errorf("fakeip: the saved map uses %s addresses from %s, this worker uses %s", family, saved.Prefix, want)
	}
	p, err := newPoolAt(want, saved.Start, saved.Next, saved.Exhausted)
	if err != nil {
		return pool{}, fmt.Errorf("fakeip: the saved map's %s %w", family, err)
	}
	return p, nil
}
