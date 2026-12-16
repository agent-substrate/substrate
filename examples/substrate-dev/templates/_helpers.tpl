{{/*
Copyright 2026 The Agent Substrate Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/}}

{{- /*
substrate-dev.coreContext is a context for the helpers of the substrate chart:
the values of the core dependency, with the global values.
*/}}
{{- define "substrate-dev.coreContext" -}}
{{- $values := mergeOverwrite (deepCopy .Values.core) (dict "global" (.Values.global | default dict)) -}}
{{- toJson (dict "Release" (dict "Name" .Release.Name "Namespace" .Release.Namespace) "Values" $values) -}}
{{- end -}}
