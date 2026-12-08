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

package atelet

import (
	"errors"
	"testing"

	"go.ate.dev/substrate/internal/apierror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSnapshotMissing(t *testing.T) {
	cause := errors.New("snapshot is missing")
	err := SnapshotMissing(cause)
	st, _ := apierror.FromError(err)
	if st.Code() != codes.NotFound || st.Message() != cause.Error() || !errors.Is(err, cause) {
		t.Fatalf("snapshot error = %v, status = %v, want NotFound with original cause", err, st)
	}
	if !IsSnapshotMissing(st.Err()) {
		t.Error("the snapshot missing reason was lost across the RPC boundary")
	}
	if IsSnapshotMissing(status.Error(codes.NotFound, "CSI volume is missing")) {
		t.Error("a bare NotFound was classified as snapshot loss")
	}
}
