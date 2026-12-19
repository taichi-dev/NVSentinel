// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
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

package validation

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nvidia/nvsentinel/store-client/pkg/query"
)

func TestRebootSucceededRequiresDistinctBootIDs(t *testing.T) {
	for _, tc := range []struct {
		name, previous, current string
		want                    bool
	}{
		{"same boot in padded receipt", " boot-a\n", "boot-a", false},
		{"same boot in padded node status", "boot-a", "\tboot-a ", false},
		{"missing previous boot", " \n", "boot-b", false},
		{"missing current boot", "boot-a", "\t ", false},
		{"distinct boots", " boot-a\n", "\tboot-b ", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conditions := []metav1.Condition{
				{Type: "SignalSent", Status: metav1.ConditionTrue, Reason: "Succeeded", Message: tc.previous},
				{Type: "NodeReady", Status: metav1.ConditionTrue, Reason: "Succeeded"},
			}
			require.Equal(t, tc.want, rebootSucceeded(conditions, tc.current))
		})
	}
}

func TestStoredAfterOrdersSharedTimestampsOnlyByObjectID(t *testing.T) {
	at := time.Now()

	sql, _ := query.New().Build(storedAfter(at, "6b10dc92b017e4065a596d7d")).ToSQL()
	require.Contains(t, sql, "id > ")
	require.NotContains(t, sql, "created_at >=")

	// PostgreSQL IDs are random UUIDs.
	sql, _ = query.New().Build(storedAfter(at, "0b9c7d7e-2f6a-4c1d-9a51-3d0f6c1e8a42")).ToSQL()
	require.Contains(t, sql, "created_at >=")
	require.Contains(t, sql, "id != ")
	require.NotContains(t, sql, "id > ")
}
