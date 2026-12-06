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

// Package model compiles a proto3 source file and provides the data model
// to represent metadata for the Substrate API.
package model

// TODO: Rename to grpcmodel to match k8smodel.

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/bufbuild/protocompile"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"k8s.io/gengo/v2/codetags"

	"go.ate.dev/substrate/api/ateapi/v1"
)

// sourceFileName is an arbitrary internal label: Build only ever compiles
// one file, so its logical name doesn't matter beyond being self-consistent
// and appearing in error messages.
const sourceFileName = "source.proto"

// GlobalParent is the ResourceAnnotation parent that stands for the whole
// Substrate installation rather than another resource.
const GlobalParent = "Global"

// API is the whole documented surface of one proto file.
type API struct {
	// Services lists every RPC service declared in the file. For example,
	// ateapi.proto's single "Control" service.
	Services []Service
	// Messages lists every message declared in the file, top-level and
	// nested, flattened into one slice. For example, "substrate.ateapi.v1.Actor" and
	// "substrate.ateapi.v1.ResourceMetadata" both appear here as top-level entries.
	Messages []Message
	// Enums lists every enum declared in the file, top-level and nested,
	// flattened the same way as Messages. For example, the top-level
	// "substrate.ateapi.v1.ActorState" appears here.
	Enums []Enum
}

// MessagesByFullName indexes a.Messages by their FullName, for looking up
// a Method's InputName/OutputName or a Field's TypeFullName.
func (a API) MessagesByFullName() map[protoreflect.FullName]Message {
	byName := make(map[protoreflect.FullName]Message, len(a.Messages))
	for _, m := range a.Messages {
		byName[m.FullName] = m
	}
	return byName
}

// Service is one RPC service. For example, ateapi.proto's "Control" service.
type Service struct {
	// FullName is the service's proto full name. For example, "substrate.ateapi.v1.Control".
	FullName protoreflect.FullName
	// Name is the service's short name. For example, "Control".
	Name protoreflect.Name
	// Comment is the service's leading doc comment. For example, "Control
	// is the primary API for Agent Substrate." Empty if fd wasn't built
	// with comments - see Build.
	Comment string
	// Methods lists every RPC the service declares, in declaration order.
	// For example, Control's GetActor, CreateActor, UpdateActor, ...
	Methods []Method
}

// Method is one RPC declared on a Service.
type Method struct {
	// Name is the RPC's name. For example, "CreateActor".
	Name protoreflect.Name
	// Comment is the method's leading doc comment. For example, "Create a
	// new Actor deriving from a given ActorTemplate."
	Comment string
	// Tags are Comment's directives, parsed as for Field.Tags.
	Tags []codetags.Tag
	// InputName is the full name of the request message, for linking. For
	// example, "substrate.ateapi.v1.CreateActorRequest" for CreateActor.
	InputName protoreflect.FullName
	// OutputName is the full name of the response message, for linking.
	// For example, "substrate.ateapi.v1.Actor" for CreateActor - most standard methods
	// return the resource itself rather than a wrapper message.
	OutputName protoreflect.FullName

	// Resource is the resource the method's (substrate.ateapi.v1.method) annotation
	// names, or "" if the method has none. For example, "Actor" for
	// SuspendActor, or "EgressPolicy" for GetActorEgressPolicy.
	Resource string
	// Preview is non-nil when the method's (substrate.ateapi.v1.method)
	// annotation marks it as part of a preview feature.
	Preview *Preview

	// ServiceFullName is the declaring service's full name. For example,
	// "substrate.ateapi.v1.Control".
	ServiceFullName protoreflect.FullName
	// ServiceName is the declaring service's short name. For example, "Control".
	ServiceName protoreflect.Name
}

// Preview is the preview metadata on a method, field, message, or enum
// annotation.
type Preview struct {
	// Features lists the preview feature gate names from internal/preview
	// that this element belongs to.
	Features []string
	// RequireGate is the runtime preview gate required to call this method or
	// set this field, or "" when access is not runtime-gated.
	RequireGate string
}

// Label formats Features for docs badges, falling back to RequireGate when
// Features is empty.
func (p *Preview) Label() string {
	if p == nil {
		return ""
	}
	if len(p.Features) > 0 {
		return strings.Join(p.Features, ", ")
	}
	return p.RequireGate
}

// Message is one message declared in the file, top-level or nested.
type Message struct {
	// FullName is the message's proto full name. For example,
	// "substrate.ateapi.v1.ResourceMetadata".
	FullName protoreflect.FullName
	// Name is the message's short name, with its enclosing message's name
	// dotted in front for a nested type. For example, "ResourceMetadata"
	// for a top-level message, or "ResumeActorRequest.Options" for a nested
	// message.
	Name string
	// ParentFullName is the enclosing message's full name, or "" for a
	// top-level message. For example, "" for "substrate.ateapi.v1.ResourceMetadata".
	ParentFullName protoreflect.FullName
	// Comment is the message's leading doc comment. For example,
	// "ResourceMetadata holds the common fields carried by every Substrate
	// resource."
	Comment string
	// Tags are Comment's directives, parsed as for Field.Tags.
	Tags []codetags.Tag
	// Fields lists the message's fields, in declaration order. For
	// example, ResourceMetadata's atespace, name, uid, version,
	// create_time, update_time.
	Fields []Field
	// ResourceAnnotation is the message's (substrate.ateapi.v1.resource) annotation, or
	// nil if the message isn't a resource. For example, non-nil for
	// "substrate.ateapi.v1.Actor"; nil for "substrate.ateapi.v1.ResourceMetadata".
	ResourceAnnotation *ResourceAnnotation
	// Preview is non-nil when the message's (substrate.ateapi.v1.message)
	// annotation marks it as part of a preview feature.
	Preview *Preview
}

// IsResource reports whether m is an API resource.
func (m Message) IsResource() bool {
	return m.ResourceAnnotation != nil
}

// ResourceAnnotation is a resource message's (substrate.ateapi.v1.resource) annotation.
type ResourceAnnotation struct {
	// Parents lists the resource types this resource is a subresource of:
	// another resource's message name, or GlobalParent. For example,
	// ["Global", "Atespace"] for AccessPolicy; empty for the top-level
	// Actor.
	Parents []string
	// Singleton is true if each parent has at most one instance of this
	// resource. For example, true for EgressPolicy.
	Singleton bool
	// Scope is whether a top-level resource belongs to an atespace. For
	// example, SCOPE_ATESPACE for Actor, or SCOPE_GLOBAL for Worker. Set
	// only on a top-level resource: a subresource has its parent's scope.
	Scope ateapi.Scope
	// Plural is the resource's plural name. For example, "AccessPolicies"
	// for AccessPolicy.
	Plural string
}

// Field is one field declared on a Message.
type Field struct {
	// Name is the field's proto name. For example, "atespace" for
	// ResourceMetadata.atespace.
	Name protoreflect.Name
	// Number is the field's proto field number. For example, 4 for
	// ResourceMetadata.version (`int64 version = 4;`).
	Number int32
	// Comment is the field's leading doc comment. For example, "version is
	// increased on every mutation." for ResourceMetadata.version.
	Comment string
	// Tags are Comment's +k8s: directives, parsed as validation-gen parses
	// them. For example, Name "k8s:maxLength" and Value "1024" for
	// "+k8s:maxLength=1024".
	Tags []codetags.Tag
	// Preview is non-nil when the field's (substrate.ateapi.v1.field)
	// annotation marks it as part of a preview feature.
	Preview *Preview

	// Repeated is true for a `repeated` field, not a map - see
	// MapValueKind for those. For example, true for
	// `repeated ExternalVolume external_volumes = 7;` on ActorStatus; false
	// for ResourceMetadata.atespace.
	Repeated bool

	// TypeDisplay is always a ready-to-render string. For example, "string"
	// for ResourceMetadata.name, "int64" for ResourceMetadata.version,
	// "repeated ExternalVolume" for ActorStatus.external_volumes,
	// "map<string, string>" for Selector.match_labels, "ActorState" for
	// ActorStatus.state, or "google.protobuf.Timestamp" for
	// ResourceMetadata.create_time.
	TypeDisplay string
	// Kind is the field's kind, as protoreflect reports it. For example,
	// StringKind for ResourceMetadata.name, MessageKind for Actor.metadata,
	// or EnumKind for ActorStatus.state. A map field is MessageKind, since
	// its entries are messages - see MapValueKind for its value's kind.
	Kind protoreflect.Kind
	// TypeFullName is set only for a singular or repeated message/enum
	// field. Empty for scalars and maps - see MapValueFullName for a map's
	// value type. For example, "substrate.ateapi.v1.ResourceMetadata" for Actor.metadata
	// (`ResourceMetadata metadata = 1;`), or "substrate.ateapi.v1.ActorState" for
	// ActorStatus.state (`ActorState state = 1;`).
	TypeFullName protoreflect.FullName
	// TypeIsExternal is true when the type isn't declared in this proto
	// file (for example, an imported well-known type). For example, true
	// for ResourceMetadata.create_time (google.protobuf.Timestamp,
	// imported from google/protobuf/timestamp.proto); false for
	// Actor.metadata (substrate.ateapi.v1.ResourceMetadata, declared in ateapi.proto
	// itself).
	TypeIsExternal bool

	// MapValueKind and MapValueFullName mirror Kind/TypeFullName, but for a
	// map field's value type. Both are empty for a field that isn't a map.
	// For example, for Selector.match_labels (`map<string, string>
	// match_labels = 1;`), MapValueKind is StringKind and MapValueFullName
	// is empty, since the map's value is a scalar; for a map with message
	// values, MapValueKind is MessageKind and MapValueFullName is the
	// message's full name.
	MapValueKind     protoreflect.Kind
	MapValueFullName protoreflect.FullName

	// OneofName is set only for a member of a real, explicit `oneof`
	// group. ateapi.proto has none today - the API forbids real oneofs by
	// convention (see lint.NoOneofs) - so OneofName is always "" for every
	// field this model currently produces.
	OneofName protoreflect.Name
	// Proto3Optional is true for a proto3 `optional` scalar - protoreflect
	// models it as a synthetic oneof, not a real one. ateapi.proto
	// declares no `optional` field today, so this is always false for
	// every field this model currently produces.
	Proto3Optional bool

	// Redacted is true for a field with the debug_redact option, which holds
	// a secret. For example, true for EnvVar.value
	// (`string value = 2 [ debug_redact = true ];`).
	Redacted bool
}

// Enum is one enum declared in the file, top-level or nested.
type Enum struct {
	// FullName is the enum's proto full name. For example, "substrate.ateapi.v1.ActorState"
	// for a top-level enum, or "substrate.ateapi.v1.Parent.Status" for one nested inside
	// a Parent message.
	FullName protoreflect.FullName
	// Name is the enum's short name, with its enclosing message's name
	// dotted in front for a nested enum. For example, "ActorState" for
	// the top-level enum, or "Parent.Status" for one nested inside Parent.
	Name string
	// ParentFullName is the enclosing message's full name, or "" for a
	// top-level enum. For example, "" for "substrate.ateapi.v1.ActorState", or
	// "substrate.ateapi.v1.Parent" for "substrate.ateapi.v1.Parent.Status".
	ParentFullName protoreflect.FullName
	// Comment is the enum's leading doc comment. ateapi.proto's ActorState
	// has none today, so this is often "" in practice even though the field
	// is populated the same way as for a message or field.
	Comment string
	// Tags are Comment's directives, parsed as for Field.Tags.
	Tags []codetags.Tag
	// Values lists the enum's values, in declaration order. For example,
	// ActorState's ACTOR_STATE_UNSPECIFIED, ACTOR_STATE_RESUMING,
	// ACTOR_STATE_RUNNING, and so on.
	Values []EnumValue
	// Preview is non-nil when the enum's (substrate.ateapi.v1.enum)
	// annotation marks it as part of a preview feature.
	Preview *Preview
}

// ValueByNumber returns e's value numbered number, or nil if none has that
// number.
func (e Enum) ValueByNumber(number int32) *EnumValue {
	for i := range e.Values {
		if e.Values[i].Number == number {
			return &e.Values[i]
		}
	}
	return nil
}

// EnumValue is one value declared on an Enum.
type EnumValue struct {
	// Name is the value's proto name. For example, "ACTOR_STATE_RESUMING"
	// for ActorState.
	Name protoreflect.Name
	// Number is the value's proto number. For example, 1 for
	// `ACTOR_STATE_RESUMING = 1;`.
	Number int32
	// Comment is the value's leading doc comment, or "" when it has none.
	Comment string
	// Tags are Comment's directives, parsed as for Field.Tags.
	Tags []codetags.Tag
}

// Build compiles source - a single, self-contained proto3 file's raw text -
// with source info retained, and walks the result into an API. source may be
// any release's ateapi.proto: annotations are read from source itself (see
// sourceOptions).
func Build(ctx context.Context, source string) (*API, error) {
	compiler := protocompile.Compiler{
		Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{
			Accessor: protocompile.SourceAccessorFromMap(map[string]string{sourceFileName: source}),
		}),
		SourceInfoMode: protocompile.SourceInfoStandard,
	}
	files, err := compiler.Compile(ctx, sourceFileName)
	if err != nil {
		return nil, fmt.Errorf("while compiling proto source: %w", err)
	}
	if len(files) != 1 {
		return nil, fmt.Errorf("expected exactly one compiled file, got %d", len(files))
	}
	return fromDescriptor(files[0])
}

// fromDescriptor walks fd into an API.
func fromDescriptor(fd protoreflect.FileDescriptor) (*API, error) {
	api := &API{}

	services := fd.Services()
	for i := range services.Len() {
		svc, err := buildService(fd, services.Get(i))
		if err != nil {
			return nil, err
		}
		api.Services = append(api.Services, svc)
	}

	if err := collectMessages(fd, fd.Messages(), api); err != nil {
		return nil, err
	}
	if err := collectEnums(fd, fd.Enums(), api); err != nil {
		return nil, err
	}

	return api, nil
}

// ScopeToService returns a copy of api with only the service named
// serviceName, plus every message/enum reachable from its methods'
// input/output types (including through map values and resource parents).
// Empty result if serviceName doesn't exist.
func ScopeToService(api *API, serviceName protoreflect.Name) *API {
	var svc *Service
	for i := range api.Services {
		if api.Services[i].Name == serviceName {
			svc = &api.Services[i]
			break
		}
	}
	if svc == nil {
		return &API{}
	}

	messagesByName := make(map[protoreflect.FullName]*Message, len(api.Messages))
	resourcesByName := map[string]protoreflect.FullName{}
	for i := range api.Messages {
		messagesByName[api.Messages[i].FullName] = &api.Messages[i]
		if api.Messages[i].IsResource() {
			resourcesByName[api.Messages[i].Name] = api.Messages[i].FullName
		}
	}

	reachableMessages := map[protoreflect.FullName]bool{}
	reachableEnums := map[protoreflect.FullName]bool{}

	var visitMessage func(name protoreflect.FullName)
	visitMessage = func(name protoreflect.FullName) {
		if reachableMessages[name] {
			return
		}
		msg, ok := messagesByName[name]
		if !ok {
			return
		}
		reachableMessages[name] = true
		if msg.IsResource() {
			for _, parent := range msg.ResourceAnnotation.Parents {
				if full, ok := resourcesByName[parent]; ok {
					visitMessage(full)
				}
			}
		}
		for _, f := range msg.Fields {
			switch f.Kind {
			case protoreflect.MessageKind:
				visitMessage(f.TypeFullName)
			case protoreflect.EnumKind:
				reachableEnums[f.TypeFullName] = true
			}
			switch f.MapValueKind {
			case protoreflect.MessageKind:
				visitMessage(f.MapValueFullName)
			case protoreflect.EnumKind:
				reachableEnums[f.MapValueFullName] = true
			}
		}
	}

	for _, m := range svc.Methods {
		visitMessage(m.InputName)
		visitMessage(m.OutputName)
	}

	out := &API{Services: []Service{*svc}}
	for i := range api.Messages {
		if reachableMessages[api.Messages[i].FullName] {
			out.Messages = append(out.Messages, api.Messages[i])
		}
	}
	for i := range api.Enums {
		if reachableEnums[api.Enums[i].FullName] {
			out.Enums = append(out.Enums, api.Enums[i])
		}
	}
	return out
}

func collectMessages(fd protoreflect.FileDescriptor, mds protoreflect.MessageDescriptors, api *API) error {
	for i := range mds.Len() {
		md := mds.Get(i)
		if md.IsMapEntry() {
			continue // synthetic per-map-field type, never a documented message.
		}
		m, err := buildMessage(fd, md)
		if err != nil {
			return err
		}
		api.Messages = append(api.Messages, m)
		if err := collectMessages(fd, md.Messages(), api); err != nil {
			return err
		}
		if err := collectEnums(fd, md.Enums(), api); err != nil {
			return err
		}
	}
	return nil
}

func collectEnums(fd protoreflect.FileDescriptor, eds protoreflect.EnumDescriptors, api *API) error {
	for i := range eds.Len() {
		e, err := buildEnum(fd, eds.Get(i))
		if err != nil {
			return err
		}
		api.Enums = append(api.Enums, e)
	}
	return nil
}

func buildService(fd protoreflect.FileDescriptor, sd protoreflect.ServiceDescriptor) (Service, error) {
	svc := Service{
		FullName: sd.FullName(),
		Name:     sd.Name(),
		Comment:  comment(fd, sd),
	}
	methods := sd.Methods()
	for i := range methods.Len() {
		md := methods.Get(i)
		annotation, err := methodAnnotation(md)
		if err != nil {
			return Service{}, err
		}
		c := comment(fd, md)
		tags, err := parseTags(md, c)
		if err != nil {
			return Service{}, err
		}
		svc.Methods = append(svc.Methods, Method{
			Name:            md.Name(),
			Comment:         c,
			Tags:            tags,
			InputName:       md.Input().FullName(),
			OutputName:      md.Output().FullName(),
			Resource:        annotation.GetResource(),
			Preview:         toPreview(annotation.GetPreview()),
			ServiceFullName: svc.FullName,
			ServiceName:     svc.Name,
		})
	}
	return svc, nil
}

func buildMessage(fd protoreflect.FileDescriptor, md protoreflect.MessageDescriptor) (Message, error) {
	opts, err := sourceOptions(md)
	if err != nil {
		return Message{}, err
	}
	annotation, err := resourceAnnotation(md, opts)
	if err != nil {
		return Message{}, err
	}
	preview, err := messagePreview(md, opts)
	if err != nil {
		return Message{}, err
	}
	c := comment(fd, md)
	tags, err := parseTags(md, c)
	if err != nil {
		return Message{}, err
	}
	m := Message{
		FullName:           md.FullName(),
		Name:               shortName(fd, md.FullName()),
		ParentFullName:     parentFullName(md),
		Comment:            c,
		Tags:               tags,
		ResourceAnnotation: annotation,
		Preview:            preview,
	}
	fields := md.Fields()
	for i := range fields.Len() {
		f, err := buildField(fd, fields.Get(i))
		if err != nil {
			return Message{}, err
		}
		m.Fields = append(m.Fields, f)
	}
	return m, nil
}

// sourceOptions returns d's options decoded again with the generated types
// in this binary. protocompile, compiling the annotations' own definitions
// from source, fills them in as dynamic messages that the generated ateapi
// extension types can't read. Decoding again resolves the extensions by field
// number, so they read the same whatever package the source declares. An
// option this binary doesn't know, such as an annotation a release declared
// under another number, is an error rather than a missing annotation.
func sourceOptions(d protoreflect.Descriptor) (proto.Message, error) {
	src := d.Options()
	b, err := proto.Marshal(src)
	if err != nil {
		return nil, fmt.Errorf("while encoding options of %s: %w", d.FullName(), err)
	}
	opts := src.ProtoReflect().Type().New().Interface()
	if err := proto.Unmarshal(b, opts); err != nil {
		return nil, fmt.Errorf("while decoding options of %s: %w", d.FullName(), err)
	}
	if len(opts.ProtoReflect().GetUnknown()) > 0 {
		return nil, fmt.Errorf("%s has options this apitool doesn't know", d.FullName())
	}
	return opts, nil
}

func toPreview(p *ateapi.Preview) *Preview {
	if p == nil {
		return nil
	}
	return &Preview{
		Features:    p.GetFeatures(),
		RequireGate: p.GetRequireGate(),
	}
}

func checkPreviewUnknown(fullName protoreflect.FullName, p *ateapi.Preview) error {
	if p != nil && len(p.ProtoReflect().GetUnknown()) > 0 {
		return fmt.Errorf("%s has a preview annotation with fields this apitool doesn't know", fullName)
	}
	return nil
}

func methodAnnotation(md protoreflect.MethodDescriptor) (*ateapi.MethodAnnotation, error) {
	opts, err := sourceOptions(md)
	if err != nil {
		return nil, err
	}
	a := proto.GetExtension(opts, ateapi.E_Method).(*ateapi.MethodAnnotation)
	if len(a.ProtoReflect().GetUnknown()) > 0 {
		return nil, fmt.Errorf("%s has a method annotation with fields this apitool doesn't know", md.FullName())
	}
	if err := checkPreviewUnknown(md.FullName(), a.GetPreview()); err != nil {
		return nil, err
	}
	return a, nil
}

func fieldPreview(field protoreflect.FieldDescriptor) (*Preview, error) {
	opts, err := sourceOptions(field)
	if err != nil {
		return nil, err
	}
	if !proto.HasExtension(opts, ateapi.E_Field) {
		return nil, nil
	}
	a := proto.GetExtension(opts, ateapi.E_Field).(*ateapi.FieldAnnotation)
	if len(a.ProtoReflect().GetUnknown()) > 0 {
		return nil, fmt.Errorf("%s has a field annotation with fields this apitool doesn't know", field.FullName())
	}
	if err := checkPreviewUnknown(field.FullName(), a.GetPreview()); err != nil {
		return nil, err
	}
	return toPreview(a.GetPreview()), nil
}

// hasExtension reports whether fd declares extType.
func hasExtension(fd protoreflect.FileDescriptor, extType protoreflect.ExtensionType) bool {
	want := extType.TypeDescriptor()
	exts := fd.Extensions()
	for i := range exts.Len() {
		ext := exts.Get(i)
		if ext.ContainingMessage().FullName() == want.ContainingMessage().FullName() &&
			ext.Number() == want.Number() {
			return true
		}
	}
	return false
}

// legacyPreview returns the preview metadata from a v1.0.x
// "+ate:preview=<Gate>" doc comment directive, or nil when comment has none.
func legacyPreview(comment string) *Preview {
	const prefix = "+ate:preview="
	for line := range strings.SplitSeq(internalNote.ReplaceAllString(comment, ""), "\n") {
		line = strings.TrimSpace(line)
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			if i := strings.IndexByte(rest, '#'); i >= 0 {
				rest = rest[:i]
			}
			if name := strings.TrimSpace(rest); name != "" {
				return &Preview{Features: []string{name}}
			}
		}
	}
	return nil
}

func resourceAnnotation(md protoreflect.MessageDescriptor, opts proto.Message) (*ResourceAnnotation, error) {
	if !proto.HasExtension(opts, ateapi.E_Resource) {
		return nil, nil
	}
	a := proto.GetExtension(opts, ateapi.E_Resource).(*ateapi.ResourceAnnotation)
	if len(a.ProtoReflect().GetUnknown()) > 0 {
		return nil, fmt.Errorf("%s has a resource annotation with fields this apitool doesn't know", md.FullName())
	}
	return &ResourceAnnotation{
		Parents:   a.GetParents(),
		Singleton: a.GetSingleton(),
		Scope:     a.GetScope(),
		Plural:    a.GetPlural(),
	}, nil
}

func messagePreview(md protoreflect.MessageDescriptor, opts proto.Message) (*Preview, error) {
	if !proto.HasExtension(opts, ateapi.E_Message) {
		return nil, nil
	}
	a := proto.GetExtension(opts, ateapi.E_Message).(*ateapi.MessageAnnotation)
	if len(a.ProtoReflect().GetUnknown()) > 0 {
		return nil, fmt.Errorf("%s has a message annotation with fields this apitool doesn't know", md.FullName())
	}
	if err := checkPreviewUnknown(md.FullName(), a.GetPreview()); err != nil {
		return nil, err
	}
	return toPreview(a.GetPreview()), nil
}

func enumPreview(ed protoreflect.EnumDescriptor) (*Preview, error) {
	opts, err := sourceOptions(ed)
	if err != nil {
		return nil, err
	}
	if !proto.HasExtension(opts, ateapi.E_Enum) {
		return nil, nil
	}
	a := proto.GetExtension(opts, ateapi.E_Enum).(*ateapi.EnumAnnotation)
	if len(a.ProtoReflect().GetUnknown()) > 0 {
		return nil, fmt.Errorf("%s has an enum annotation with fields this apitool doesn't know", ed.FullName())
	}
	if err := checkPreviewUnknown(ed.FullName(), a.GetPreview()); err != nil {
		return nil, err
	}
	return toPreview(a.GetPreview()), nil
}

func buildField(fd protoreflect.FileDescriptor, field protoreflect.FieldDescriptor) (Field, error) {
	c := comment(fd, field)
	tags, err := parseTags(field, c)
	if err != nil {
		return Field{}, err
	}
	preview, err := fieldPreview(field)
	if err != nil {
		return Field{}, err
	}
	if preview == nil && !hasExtension(fd, ateapi.E_Field) {
		preview = legacyPreview(c)
	}
	f := Field{
		Name:     field.Name(),
		Number:   int32(field.Number()),
		Comment:  c,
		Tags:     tags,
		Preview:  preview,
		Repeated: field.IsList(),
		Kind:     field.Kind(),
		Redacted: field.Options().(*descriptorpb.FieldOptions).GetDebugRedact(),
	}

	switch {
	case field.IsMap():
		f.TypeDisplay = fmt.Sprintf("map<%s, %s>", scalarOrTypeName(fd, field.MapKey()), scalarOrTypeName(fd, field.MapValue()))
		f.MapValueKind = field.MapValue().Kind()
		switch f.MapValueKind {
		case protoreflect.MessageKind, protoreflect.GroupKind:
			f.MapValueFullName = field.MapValue().Message().FullName()
		case protoreflect.EnumKind:
			f.MapValueFullName = field.MapValue().Enum().FullName()
		}
	case field.Kind() == protoreflect.MessageKind || field.Kind() == protoreflect.GroupKind:
		name := shortName(fd, field.Message().FullName())
		f.TypeFullName = field.Message().FullName()
		f.TypeIsExternal = field.Message().ParentFile() != fd
		f.TypeDisplay = repeatedPrefix(field) + name
	case field.Kind() == protoreflect.EnumKind:
		name := shortName(fd, field.Enum().FullName())
		f.TypeFullName = field.Enum().FullName()
		f.TypeIsExternal = field.Enum().ParentFile() != fd
		f.TypeDisplay = repeatedPrefix(field) + name
	default:
		f.TypeDisplay = repeatedPrefix(field) + field.Kind().String()
	}

	if oneof := field.ContainingOneof(); oneof != nil {
		if oneof.IsSynthetic() {
			f.Proto3Optional = true
		} else {
			f.OneofName = oneof.Name()
		}
	}

	return f, nil
}

func buildEnum(fd protoreflect.FileDescriptor, ed protoreflect.EnumDescriptor) (Enum, error) {
	preview, err := enumPreview(ed)
	if err != nil {
		return Enum{}, err
	}
	c := comment(fd, ed)
	tags, err := parseTags(ed, c)
	if err != nil {
		return Enum{}, err
	}
	e := Enum{
		FullName:       ed.FullName(),
		Name:           shortName(fd, ed.FullName()),
		ParentFullName: parentFullName(ed),
		Comment:        c,
		Tags:           tags,
		Preview:        preview,
	}
	values := ed.Values()
	for i := range values.Len() {
		v := values.Get(i)
		c := comment(fd, v)
		tags, err := parseTags(v, c)
		if err != nil {
			return Enum{}, err
		}
		e.Values = append(e.Values, EnumValue{
			Name:    v.Name(),
			Number:  int32(v.Number()),
			Comment: c,
			Tags:    tags,
		})
	}
	return e, nil
}

func repeatedPrefix(field protoreflect.FieldDescriptor) string {
	if field.IsList() {
		return "repeated "
	}
	return ""
}

// scalarOrTypeName names a map key or value field's type: the scalar kind
// name, or the message/enum's short name.
func scalarOrTypeName(fd protoreflect.FileDescriptor, mapField protoreflect.FieldDescriptor) string {
	switch mapField.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return shortName(fd, mapField.Message().FullName())
	case protoreflect.EnumKind:
		return shortName(fd, mapField.Enum().FullName())
	default:
		return mapField.Kind().String()
	}
}

// shortName strips fd's package prefix from a full name. For example,
// "substrate.ateapi.v1.Actor.Status" -> "Actor.Status".
func shortName(fd protoreflect.FileDescriptor, full protoreflect.FullName) string {
	return strings.TrimPrefix(string(full), string(fd.Package())+".")
}

// parentFullName returns d's enclosing message's full name, or "" if d is
// declared at the top level of the file.
func parentFullName(d protoreflect.Descriptor) protoreflect.FullName {
	if md, ok := d.Parent().(protoreflect.MessageDescriptor); ok {
		return md.FullName()
	}
	return ""
}

func comment(fd protoreflect.FileDescriptor, d protoreflect.Descriptor) string {
	return strings.TrimSpace(fd.SourceLocations().ByDescriptor(d).LeadingComments)
}

// parseTags parses the directives in d's doc comment with codetags, as
// validation-gen does.
func parseTags(d protoreflect.Descriptor, comment string) ([]codetags.Tag, error) {
	var lines []string
	for line := range strings.SplitSeq(comment, "\n") {
		if IsDirective(line) {
			lines = append(lines, strings.TrimPrefix(strings.TrimSpace(line), "+"))
		}
	}
	tags, err := codetags.ParseAll(lines)
	if err != nil {
		return nil, fmt.Errorf("while parsing the directives of %s: %w", d.FullName(), err)
	}
	return tags, nil
}

// PublicDoc returns the part of a doc comment meant for readers of the API:
// the comment without its internal notes, written between "(--" and "--)",
// and without its directive lines. Older releases (v1.0.x) also wrote
// "+ate:preview=..." directives, so "+ate:" lines are stripped here too.
func PublicDoc(comment string) string {
	lines := strings.Split(internalNote.ReplaceAllString(comment, ""), "\n")
	lines = slices.DeleteFunc(lines, func(line string) bool {
		return IsDirective(line) || strings.HasPrefix(strings.TrimSpace(line), "+ate:")
	})
	lines = collapseBlankRuns(lines)
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

// internalNote matches an internal note in a doc comment, which may span
// lines. For example, "(-- The bound is a guardrail. --)".
var internalNote = regexp.MustCompile(`(?s)\(--.*?--\)`)

// Summary returns the first paragraph of comment's PublicDoc: the short
// description shown where the whole doc doesn't fit, such as a table.
func Summary(comment string) string {
	lines := strings.Split(PublicDoc(comment), "\n")
	if i := slices.IndexFunc(lines, isBlank); i >= 0 {
		lines = lines[:i]
	}
	return strings.Join(lines, "\n")
}

// IsDirective reports whether line is a validation-gen directive, e.g.
// "+k8s:required".
func IsDirective(line string) bool {
	return strings.HasPrefix(strings.TrimSpace(line), "+k8s:")
}

// collapseBlankRuns replaces each run of consecutive blank lines with one.
func collapseBlankRuns(lines []string) []string {
	var out []string
	for i, line := range lines {
		if i > 0 && isBlank(line) && isBlank(lines[i-1]) {
			continue
		}
		out = append(out, line)
	}
	return out
}

func isBlank(line string) bool {
	return strings.TrimSpace(line) == ""
}

// Verb is a standard method's verb, which its name starts with (style
// guide section #3).
type Verb string

const (
	VerbGet    Verb = "Get"
	VerbList   Verb = "List"
	VerbCreate Verb = "Create"
	VerbUpdate Verb = "Update"
	VerbDelete Verb = "Delete"
)

// StandardVerbs lists every standard verb.
var StandardVerbs = []Verb{VerbGet, VerbList, VerbCreate, VerbUpdate, VerbDelete}

// ParseStandardMethod parses methodName as a standard method on resource:
// the verb, then one of resource's parents (none for a top-level
// resource), then resource as ResourceNameFor names it. It returns the
// verb and the parent ("" for a top-level resource). ok is false for a
// custom method, and for a standard method named any other way.
func ParseStandardMethod(methodName protoreflect.Name, resource Message) (v Verb, parent string, ok bool) {
	parents := resource.ResourceAnnotation.Parents
	if len(parents) == 0 {
		parents = []string{""}
	}
	for _, p := range parents {
		for _, sv := range StandardVerbs {
			if string(methodName) == string(sv)+p+ResourceNameFor(sv, resource) {
				return sv, p, true
			}
		}
	}
	return "", "", false
}

// ResourceNameFor is how a method with verb v names resource: by its
// plural for List, and by its name otherwise. For example, "Actors" in
// ListActors, but "Actor" in GetActor.
func ResourceNameFor(v Verb, resource Message) string {
	if v == VerbList {
		return resource.ResourceAnnotation.Plural
	}
	return resource.Name
}

// Resource pairs a resource message with every method (across services)
// whose annotation names it, in encounter order.
type Resource struct {
	Message Message
	Methods []Method
}

// Resources groups api's methods by the resource their annotation names,
// one group per annotated message, in api.Messages order. Fails if a method
// has no annotation or names a message that isn't a resource, if a resource
// names a parent that is neither GlobalParent nor another resource, if a
// resource has no plural, or if a top-level resource has no scope or a
// subresource has one.
func Resources(api *API) ([]Resource, error) {
	var resources []Resource
	for _, m := range api.Messages {
		if m.IsResource() {
			resources = append(resources, Resource{Message: m})
		}
	}

	// resources's length is fixed by now, so taking addresses into it is safe.
	byName := make(map[string]*Resource, len(resources))
	for i := range resources {
		byName[resources[i].Message.Name] = &resources[i]
	}

	for _, r := range resources {
		if err := validateAnnotation(r.Message, byName); err != nil {
			return nil, err
		}
	}

	for _, svc := range api.Services {
		for _, method := range svc.Methods {
			if method.Resource == "" {
				return nil, fmt.Errorf("%s.%s: no resource annotation - add `option (substrate.ateapi.v1.method).resource = \"<Resource>\";`", svc.Name, method.Name)
			}
			r, ok := byName[method.Resource]
			if !ok {
				return nil, fmt.Errorf("%s.%s: annotated resource %q is not a resource in this API - annotate its message with (substrate.ateapi.v1.resource)", svc.Name, method.Name, method.Resource)
			}
			r.Methods = append(r.Methods, method)
		}
	}

	return resources, nil
}

// validateAnnotation checks resource's (substrate.ateapi.v1.resource) annotation: each
// parent is GlobalParent or a resource in byName, the plural is set, and a
// scope is set exactly when resource is top-level.
func validateAnnotation(resource Message, byName map[string]*Resource) error {
	annotation := resource.ResourceAnnotation
	for _, parent := range annotation.Parents {
		if _, ok := byName[parent]; !ok && parent != GlobalParent {
			return fmt.Errorf("%s: parent %q is neither %q nor a resource in this API", resource.FullName, parent, GlobalParent)
		}
	}
	if annotation.Plural == "" {
		return fmt.Errorf("%s: resource has no plural - set `plural` in its (substrate.ateapi.v1.resource) annotation", resource.FullName)
	}
	if len(annotation.Parents) == 0 && annotation.Scope == ateapi.Scope_SCOPE_UNSPECIFIED {
		return fmt.Errorf("%s: top-level resource has no scope - set `scope` in its (substrate.ateapi.v1.resource) annotation", resource.FullName)
	}
	if len(annotation.Parents) > 0 && annotation.Scope != ateapi.Scope_SCOPE_UNSPECIFIED {
		return fmt.Errorf("%s: subresource has scope %s - a subresource has its parent's scope, so leave `scope` unset", resource.FullName, annotation.Scope)
	}
	return nil
}
