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

package printer

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestPrintCSIDrivers(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	csiNFS := &ateapi.CsiDriver{
		Metadata:           &ateapi.ResourceMetadata{Name: "csi-nfs", Uid: "u-1", Version: 1, CreateTime: timestamppb.New(now.Add(-10 * time.Minute))},
		DriverName:         "nfs.csi.k8s.io",
		ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "csi-nfs.kube-system.svc", Port: 50052},
		Tls:                &ateapi.CsiDriverTlsConfig{ServerName: "csi-nfs.kube-system.svc"},
	}
	csiPD := &ateapi.CsiDriver{
		Metadata:           &ateapi.ResourceMetadata{Name: "csi-pd", CreateTime: timestamppb.New(now.Add(-5 * time.Hour))},
		DriverName:         "pd.csi.storage.gke.io",
		ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "::1", Port: 9000},
	}

	var buf bytes.Buffer
	if err := PrintCSIDriversTo(&buf, []*ateapi.CsiDriver{csiPD, csiNFS}, "table"); err != nil {
		t.Fatalf("PrintCSIDriversTo(table) error = %v", err)
	}
	wantTable := "NAME      DRIVER                  CONTROLLER-ENDPOINT             TLS                   AGE\n" +
		"csi-nfs   nfs.csi.k8s.io          csi-nfs.kube-system.svc:50052   mtls (pod-identity)   10m\n" +
		"csi-pd    pd.csi.storage.gke.io   [::1]:9000                      disabled              5h\n"
	if diff := cmp.Diff(wantTable, buf.String()); diff != "" {
		t.Errorf("table mismatch (-want +got):\n%s", diff)
	}

	for _, tc := range []struct {
		name, format string
		single       bool
		wantSub      []string
		wantErr      bool
	}{
		{name: "list json", format: "json", wantSub: []string{`"csiDrivers"`, `"driverName": "nfs.csi.k8s.io"`}},
		{name: "list yaml", format: "yaml", wantSub: []string{"csiDrivers:", "driverName: nfs.csi.k8s.io"}},
		{name: "single json bare object", single: true, format: "json", wantSub: []string{`"driverName": "nfs.csi.k8s.io"`, `"uid": "u-1"`}},
		{name: "single yaml bare object", single: true, format: "yaml", wantSub: []string{"driverName: nfs.csi.k8s.io", "uid: u-1", `version: "1"`}},
		{name: "single table", single: true, format: "table", wantSub: []string{"NAME", "csi-nfs   nfs.csi.k8s.io   csi-nfs.kube-system.svc:50052   mtls (pod-identity)   10m"}},
		{name: "unsupported list format", format: "xml", wantErr: true},
		{name: "unsupported single format", single: true, format: "xml", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			var err error
			if tc.single {
				err = PrintCSIDriverTo(&out, csiNFS, tc.format)
			} else {
				err = PrintCSIDriversTo(&out, []*ateapi.CsiDriver{csiNFS}, tc.format)
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tc.wantErr)
			}
			for _, w := range tc.wantSub {
				if !strings.Contains(out.String(), w) {
					t.Errorf("output = %q, want substring %q", out.String(), w)
				}
			}
		})
	}
}
