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

// The provider's /statusz page, mirroring the atenet router's: one handler
// serving an HTML dashboard by default and JSON under ?format=json (or
// Accept: application/json). It shows the provider's configuration as the
// running process holds it — notably the authorization policy in force, which
// stays at the last version that loaded while the file on disk fails to parse.
// Names and configuration only, never secret values.
package main

import (
	"encoding/json"
	"html/template"
	"net/http"
	"os"
	"strings"

	"github.com/spf13/pflag"

	"go.ate.dev/substrate/internal/version"
)

// statusContext is the /statusz payload; the JSON form is the contract tests
// and tooling read, the HTML form renders the same data.
type statusContext struct {
	Version      string            `json:"version"`
	ProviderName string            `json:"provider_name"`
	Args         string            `json:"args"`
	Flags        map[string]string `json:"flags"`
	InjectorSAN  string            `json:"injector_san"`
	// AuthzMode is the --authz-mode in use.
	AuthzMode string `json:"authz_mode"`
	// AccessReview describes the review each fetch must pass. It is set
	// only in kubernetes-rbac mode.
	AccessReview       string                      `json:"access_review,omitempty"`
	PolicyGrants       map[string][]string         `json:"policy_grants"`
	PolicyGrantDetails map[string][]NamespaceGrant `json:"policy_grant_details"`
	PolicyError        string                      `json:"policy_error,omitempty"`
}

// HasGrants reports whether the policy grants any namespace. A policy can list
// an atespace with no namespaces, which grants nothing.
func (c statusContext) HasGrants() bool {
	for _, grants := range c.PolicyGrantDetails {
		if len(grants) > 0 {
			return true
		}
	}
	return false
}

// newStatuszHandler serves /statusz over the provider's state.
func newStatuszHandler(srv *Server) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		flags := make(map[string]string)
		pflag.VisitAll(func(f *pflag.Flag) { flags[f.Name] = f.Value.String() })

		data := statusContext{
			Version:      version.String(),
			ProviderName: ProviderName,
			Args:         strings.Join(os.Args, " "),
			Flags:        flags,
			InjectorSAN:  *injectorIdentity,
			AuthzMode:    srv.AuthzMode(),
		}
		srv.authz.describe(&data)

		if strings.Contains(req.Header.Get("Accept"), "application/json") || req.URL.Query().Get("format") == "json" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(data)
			return
		}

		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_ = statuszTemplate.Execute(w, data)
	}
}

var statuszTemplate = template.Must(template.New("statusz").Parse(`<!DOCTYPE html>
<html>
<head><title>k8s-credential-provider statusz</title>
<style>
body { font-family: monospace; margin: 2em; }
table { border-collapse: collapse; margin-bottom: 2em; }
th, td { border: 1px solid #999; padding: 4px 8px; text-align: left; }
th { background: #eee; }
</style>
</head>
<body>
<h1>k8s-credential-provider</h1>
<p>version: {{.Version}}<br>
provider: {{.ProviderName}}<br>
required caller SAN: {{.InjectorSAN}}<br>
args: {{.Args}}</p>

<h2>Authorization</h2>
<p>mode: {{.AuthzMode}}</p>
{{if eq .AuthzMode "kubernetes-rbac"}}
<p>each fetch must pass a LocalSubjectAccessReview: {{.AccessReview}}</p>
{{else if eq .AuthzMode "namespace-policy"}}
{{if .PolicyError}}<p><b>policy file failed to load, previous policy in force:</b> {{.PolicyError}}</p>{{end}}
{{if .HasGrants}}
<table>
<tr><th>atespace</th><th>namespace</th><th>secret selector</th></tr>
{{range $atespace, $grants := .PolicyGrantDetails}}
{{range $grants}}
<tr><td>{{$atespace}}</td><td>{{.Namespace}}</td><td>{{if .MatchLabels}}{{range $k, $v := .MatchLabels}}{{$k}}={{$v}} {{end}}{{else}}*{{end}}</td></tr>
{{end}}
{{end}}
</table>
{{else}}
<p><b>no grants</b>: every request is denied.</p>
{{end}}
{{end}}

<h2>Flags</h2>
<table>
<tr><th>flag</th><th>value</th></tr>
{{range $name, $value := .Flags}}
<tr><td>{{$name}}</td><td>{{$value}}</td></tr>
{{end}}
</table>
</body>
</html>
`))
