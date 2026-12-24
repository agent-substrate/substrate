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
	"fmt"

	"go.ate.dev/substrate/internal/apierror"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	snapshotMissingDomain = "substrate.dev"
	snapshotMissingReason = "RESTORE_SNAPSHOT_MISSING"
)

// SnapshotMissing reports that Restore found neither a usable local snapshot
// nor an uploaded copy.
func SnapshotMissing(err error) error {
	st, detailErr := status.New(codes.NotFound, err.Error()).WithDetails(
		&errdetails.ErrorInfo{Domain: snapshotMissingDomain, Reason: snapshotMissingReason},
	)
	if detailErr != nil {
		return fmt.Errorf("%w: %w", err, detailErr)
	}
	return apierror.PreserveStatus(st, err)
}

// IsSnapshotMissing reports whether Restore explicitly reported snapshot loss.
func IsSnapshotMissing(err error) bool {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.NotFound {
		return false
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok &&
			info.GetDomain() == snapshotMissingDomain && info.GetReason() == snapshotMissingReason {
			return true
		}
	}
	return false
}
