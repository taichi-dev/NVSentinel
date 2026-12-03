// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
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

package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRequirePodTerminationRejectsForceDeletion(t *testing.T) {
	for _, policy := range []string{
		`[[userNamespaces]]
name = "*"
mode = "DeleteAfterTimeout"`,
		`[[podDrainPolicies]]
name = "workers"
podSelector = "app=worker"
mode = "DeleteAfterTimeout"`,
	} {
		t.Run(policy, func(t *testing.T) {
			_, err := LoadTomlConfigFromString("requirePodTermination = true\n" + policy + "\n" + renderedEntityTypes)
			require.ErrorContains(t, err, "requirePodTermination")
		})
	}
}
