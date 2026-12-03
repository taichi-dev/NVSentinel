// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package controller

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	annotationutil "github.com/nvidia/nvsentinel/commons/pkg/annotation"
	"github.com/nvidia/nvsentinel/commons/pkg/kubeclient"
	"github.com/nvidia/nvsentinel/commons/pkg/labels"
	"github.com/nvidia/nvsentinel/lifecycle-manager/api/v1alpha1"
)

const uncordonReasonValidationSucceeded = "ValidationSucceeded"

// conditionTypeReleaseBlocked is set on a ValidationRequest whose test groups all succeeded but whose nodes were not
// released, because at least one node no longer satisfied the readiness criteria when the request completed.
const conditionTypeReleaseBlocked = "ReleaseBlocked"

// readinessViolation names a node and the first readiness criterion it failed at release.
type readinessViolation struct {
	node      string
	criterion string
}

// readinessViolations lists the nodes of a completing request that no longer satisfy the readiness criteria.
type readinessViolations []readinessViolation

func (v readinessViolations) message() string {
	parts := make([]string, 0, len(v))

	for _, violation := range v {
		parts = append(parts, fmt.Sprintf("node %q failed readiness criterion %q", violation.node, violation.criterion))
	}

	return strings.Join(parts, "; ")
}

// validationStateLabelKey is a node label that mirrors the validation-session and
// active-validation-request annotations
const validationStateLabelKey = "nvsentinel.nvidia.com/validation-state"

type validationStateLabelValue string

const (
	validatingLabelValue        validationStateLabelValue = "validating"
	validationPendingLabelValue validationStateLabelValue = "validation-pending"
	validationFailedLabelValue  validationStateLabelValue = "validation-failed"
)

func reconcileValidationStateLabel(node *corev1.Node) (bool, error) {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		return false, err
	}

	newValue := deriveValidationStateLabel(node.Annotations[annotationActiveValidationRequest], entries)

	current, exists := node.Labels[validationStateLabelKey]

	if len(newValue) == 0 {
		if !exists {
			return false, nil
		}

		delete(node.Labels, validationStateLabelKey)

		return true, nil
	}

	if exists && current == string(newValue) {
		return false, nil
	}

	if node.Labels == nil {
		node.Labels = make(map[string]string)
	}

	node.Labels[validationStateLabelKey] = string(newValue)

	return true, nil
}

func deriveValidationStateLabel(activeValidationRequest string,
	entries []annotationutil.ValidationSessionEntry) validationStateLabelValue {
	if len(entries) == 0 {
		return ""
	}

	if len(activeValidationRequest) != 0 {
		return validatingLabelValue
	}

	for _, e := range entries {
		if !e.Failed {
			return validationPendingLabelValue
		}
	}

	return validationFailedLabelValue
}

func (r *ValidationRequestReconciler) addToSessionAndCheckEligibility(ctx context.Context, ns v1alpha1.NodeSpec,
	validationRequest *v1alpha1.ValidationRequest, criteria []v1alpha1.CriteriaSpec,
	resolvedTests []string) (exists bool, ready bool, err error) {
	var node corev1.Node
	if err := r.Get(ctx, client.ObjectKey{Name: ns.Name}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return false, false, nil
		}

		return false, false, fmt.Errorf("get node %q: %w", ns.Name, err)
	}

	if err := r.updateValidationSession(ctx, ns.Name, validationRequest, resolvedTests); err != nil {
		return true, false, fmt.Errorf("ensure session on node %q: %w", ns.Name, err)
	}

	if !validationBootMatches(validationRequest, &node) {
		return true, false, nil
	}

	activeValidationRequest := node.Annotations[annotationActiveValidationRequest]
	if len(activeValidationRequest) != 0 && activeValidationRequest != validationRequest.Name {
		slog.InfoContext(ctx, "Node claimed by another validation request, waiting", "node", ns.Name,
			"activeValidationRequest", activeValidationRequest)

		return true, false, nil
	}

	failedCriteria, err := evaluateCriteria(ctx, r.Client, &node, criteria, r.ReadinessPrograms,
		r.ResourceSliceWatch.Enabled)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to check node readiness", "node", ns.Name, "error", err)
		return true, false, fmt.Errorf("failed to check node readiness: %w", err)
	}

	if len(failedCriteria) != 0 {
		slog.InfoContext(ctx, "Node not ready, waiting", "node", ns.Name, "criterion", failedCriteria)
		return true, false, nil
	}

	return true, true, nil
}

func (r *ValidationRequestReconciler) updateValidationSession(ctx context.Context, nodeName string,
	validationRequest *v1alpha1.ValidationRequest, tests []string) error {
	return r.patchNodeWithRetry(ctx, nodeName, func(node *corev1.Node) (bool, error) {
		entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
		if err != nil {
			return false, err
		}

		for _, e := range entries {
			if e.Name == validationRequest.Name {
				return false, nil
			}
		}

		allowed := requestAllowsCordonRelease(validationRequest)
		entries = append(entries, annotationutil.ValidationSessionEntry{
			Name: validationRequest.Name, Tests: tests,
			BootID: validationRequest.Annotations[annotationutil.ValidationBootID], CordonReleaseAllowed: &allowed,
		})

		if node.Annotations == nil {
			node.Annotations = make(map[string]string)
		}

		annotation, err := annotationutil.MarshalValidationSession(entries)
		if err != nil {
			return false, err
		}

		node.Annotations[annotationutil.ValidationSessionKey] = annotation

		return true, nil
	})
}

// releaseNodesFromSuccessfulRequest removes the request from the session of every node and releases the scheduling
// gate of each node whose session becomes empty. Every node of the request is evaluated against the readiness criteria
// before any node is released, and each node is evaluated again on the Node that the patch attempt re-read. A fault
// recorded between that read and the write makes the patch conflict, and the retry re-reads and re-evaluates the node.
// The nodes that fail a criterion are returned; no node is released from the first of them on.
func (r *ValidationRequestReconciler) releaseNodesFromSuccessfulRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, supersedeTests []string) (readinessViolations, error) {
	violations, err := r.checkNodesReadyForRelease(ctx, validationRequest)
	if err != nil || len(violations) > 0 {
		return violations, err
	}

	for _, ns := range validationRequest.Spec.Nodes {
		var violation *readinessViolation

		err := r.patchNodeWithRetry(ctx, ns.Name, func(node *corev1.Node) (bool, error) {
			criterion, err := r.failedReleaseCriterion(ctx, node, validationRequest)
			if err != nil {
				return false, fmt.Errorf("check readiness of node %q: %w", node.Name, err)
			}

			if len(criterion) != 0 {
				violation = &readinessViolation{node: node.Name, criterion: criterion}

				return false, nil
			}

			gate := r.schedulingGateForRelease(validationRequest, node)

			changed, err := releaseNodeFromSession(node, validationRequest.Name, supersedeTests, gate)
			if err == nil {
				r.logRetainedCordon(ctx, validationRequest, node, gate)
			}

			return changed, err
		})
		if err != nil {
			return nil, fmt.Errorf("release node %q from successful request: %w", ns.Name, err)
		}

		if violation != nil {
			return readinessViolations{*violation}, nil
		}
	}

	return nil, nil
}

// logRetainedCordon records that a released node kept a cordon that NVSentinel did not apply.
func (r *ValidationRequestReconciler) logRetainedCordon(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest, node *corev1.Node, gate *v1alpha1.SchedulingGateConfig) {
	if gate != r.Config.Validation.Spec.SchedulingGate &&
		len(node.Annotations[annotationutil.ValidationSessionKey]) == 0 {
		slog.InfoContext(ctx, "Validation released the node but kept a cordon that NVSentinel did not apply",
			"validationRequest", validationRequest.Name, "node", node.Name)
	}
}

// checkNodesReadyForRelease evaluates the readiness criteria against the live Node of every node of the request and
// returns the nodes that fail a criterion. A deleted node is skipped.
func (r *ValidationRequestReconciler) checkNodesReadyForRelease(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) (readinessViolations, error) {
	var violations readinessViolations

	for _, ns := range validationRequest.Spec.Nodes {
		var node corev1.Node
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: ns.Name}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}

			return nil, fmt.Errorf("get node %q before validation release: %w", ns.Name, err)
		}

		criterion, err := r.failedReleaseCriterion(ctx, &node, validationRequest)
		if err != nil {
			return nil, fmt.Errorf("check readiness of node %q: %w", ns.Name, err)
		}

		if len(criterion) != 0 {
			violations = append(violations, readinessViolation{node: ns.Name, criterion: criterion})
		}
	}

	return violations, nil
}

func validationBootMatches(request *v1alpha1.ValidationRequest, node *corev1.Node) bool {
	boot, bound := request.Annotations[annotationutil.ValidationBootID]
	return !bound || (boot != "" && boot == node.Status.NodeInfo.BootID && annotationutil.HasNodeOwner(request, node))
}

func (r *ValidationRequestReconciler) failedReleaseCriterion(ctx context.Context, node *corev1.Node,
	request *v1alpha1.ValidationRequest) (string, error) {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		return "", err
	}

	for _, entry := range entries {
		if entry.Name == request.Name && entry.BootID != "" &&
			entry.BootID != request.Annotations[annotationutil.ValidationBootID] {
			return "validated-boot", nil
		}
	}

	if !validationBootMatches(request, node) {
		return "validated-boot", nil
	}

	if _, bound := request.Annotations[annotationutil.ValidationBootID]; bound {
		if !annotationutil.IsEmptyValue(node.Annotations[annotationutil.QuarantineHealthEvent]) {
			return "active-quarantine", nil
		}

		if !requiredTestsPassed(request, node.Name) {
			return "required-test-passed", nil
		}
	}

	return evaluateCriteria(ctx, r.Client, node, r.Config.Validation.Spec.ReadinessCriteria,
		r.ReadinessPrograms, r.ResourceSliceWatch.Enabled)
}

func requiredTestsPassed(request *v1alpha1.ValidationRequest, nodeName string) bool {
	for _, test := range request.Spec.Tests {
		passed := slices.ContainsFunc(request.Status.TestGroups, func(group v1alpha1.TestGroupStatus) bool {
			return group.Phase == v1alpha1.PhaseSucceeded && slices.Contains(group.Nodes, nodeName) &&
				slices.Contains(group.Tests, test)
		})
		if !passed {
			return false
		}
	}

	return len(request.Spec.Tests) > 0
}

// releaseNodesFromDeletedRequest removes the deleted request from the session of every node. A node whose session
// becomes empty is released only when it satisfies the readiness criteria; otherwise its scheduling gate is retained.
func (r *ValidationRequestReconciler) releaseNodesFromDeletedRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	for _, ns := range validationRequest.Spec.Nodes {
		retainedCriterion := ""

		err := r.patchNodeWithRetry(ctx, ns.Name, func(node *corev1.Node) (bool, error) {
			// Retain a failed entry so deleting a second, unrelated request cannot release the gate.
			_, quarantine := validationRequest.Annotations[annotationCordonPreExisting]

			_, bound := validationRequest.Annotations[annotationutil.ValidationBootID]
			if quarantine || bound {
				return markNodeSessionEntryFailed(node, validationRequest.Name)
			}

			schedulingGate, criterion, err := r.schedulingGateForDeletion(ctx, node, validationRequest)
			if err != nil {
				return false, err
			}

			retainedCriterion = criterion

			return releaseNodeFromSession(node, validationRequest.Name, nil, schedulingGate)
		})
		if err != nil {
			return fmt.Errorf("remove deleted request %q from node %q: %w", validationRequest.Name, ns.Name, err)
		}

		if len(retainedCriterion) != 0 {
			slog.WarnContext(ctx, "Deleted a validation request from a node that fails readiness; "+
				"scheduling gate retained", "validationRequest", validationRequest.Name, "node", ns.Name,
				"criterion", retainedCriterion)
		}
	}

	return nil
}

// schedulingGateForDeletion returns the scheduling gate to release when the deleted request leaves the session of the
// node: the configured gate when the node satisfies the readiness criteria, otherwise nil, so the gate is retained,
// together with the name of the failing criterion. Whether the session becomes empty is left to releaseNodeFromSession.
// A criterion that cannot be evaluated against the Node, for example one that indexes a label the Node no longer
// carries, is treated as failed so the deletion completes with the gate retained instead of waiting for the Node to
// change.
func (r *ValidationRequestReconciler) schedulingGateForDeletion(ctx context.Context, node *corev1.Node,
	validationRequest *v1alpha1.ValidationRequest) (*v1alpha1.SchedulingGateConfig, string, error) {
	criterion, err := evaluateCriteria(ctx, r.Client, node, r.Config.Validation.Spec.ReadinessCriteria,
		r.ReadinessPrograms, r.ResourceSliceWatch.Enabled)
	if err != nil {
		if len(criterion) == 0 {
			return nil, "", fmt.Errorf("check readiness of node %q: %w", node.Name, err)
		}

		slog.WarnContext(ctx, "Readiness criterion could not be evaluated while deleting a validation request; "+
			"treating it as failed", "validationRequest", validationRequest.Name, "node", node.Name,
			"criterion", criterion, "error", err)
	}

	if len(criterion) != 0 {
		return nil, criterion, nil
	}

	return r.schedulingGateForRelease(validationRequest, node), "", nil
}

const annotationCordonPreExisting = annotationutil.CordonPreExisting

// Requests without a recorded cordon decision retain their configured release behavior.
func requestAllowsCordonRelease(request *v1alpha1.ValidationRequest) bool {
	preExisting, recorded := request.Annotations[annotationCordonPreExisting]

	return !recorded || preExisting == "false"
}

// schedulingGateForRelease preserves a pre-existing cordon unless another request in this session authorizes
// its release. Taints still follow the configured policy.
func (r *ValidationRequestReconciler) schedulingGateForRelease(validationRequest *v1alpha1.ValidationRequest,
	node *corev1.Node) *v1alpha1.SchedulingGateConfig {
	gate := r.Config.Validation.Spec.SchedulingGate
	if gate == nil || !gate.Cordon.Remove || !node.Spec.Unschedulable ||
		requestAllowsCordonRelease(validationRequest) || sessionAllowsCordonRelease(node) {
		return gate
	}

	keepCordon := *gate
	keepCordon.Cordon.Remove = false

	return &keepCordon
}

func sessionAllowsCordonRelease(node *corev1.Node) bool {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		// releaseNodeFromSession reports this error before it changes the node.
		return false
	}

	return entriesAllowCordonRelease(entries)
}

func entriesAllowCordonRelease(entries []annotationutil.ValidationSessionEntry) bool {
	return slices.ContainsFunc(entries, func(entry annotationutil.ValidationSessionEntry) bool {
		return entry.CordonReleaseAllowed == nil || *entry.CordonReleaseAllowed
	})
}

func releaseNodeFromSession(node *corev1.Node, validationRequestName string, supersedeTests []string,
	schedulingGate *v1alpha1.SchedulingGateConfig) (bool, error) {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		return false, err
	}

	remaining, sessionBecameEmpty := removeSessionEntry(entries, validationRequestName, supersedeTests)

	changed := false

	if len(remaining) != len(entries) {
		if sessionBecameEmpty {
			delete(node.Annotations, annotationutil.ValidationSessionKey)
		} else {
			annotation, err := annotationutil.MarshalValidationSession(remaining)
			if err != nil {
				return false, err
			}

			node.Annotations[annotationutil.ValidationSessionKey] = annotation
		}

		changed = true
	}

	if node.Annotations[annotationActiveValidationRequest] == validationRequestName {
		delete(node.Annotations, annotationActiveValidationRequest)

		changed = true
	}

	if pending := node.Annotations[annotationutil.QuarantineValidationRequest]; pending != "" {
		if !completesHandoff(pending, validationRequestName, entries) {
			return changed, nil
		}

		delete(node.Annotations, annotationutil.QuarantineValidationRequest)

		changed = true
	}

	if sessionBecameEmpty && applySchedulingGateRelease(node, schedulingGate) {
		changed = true
	}

	return changed, nil
}

// Another request can finish before the boot-bound request registers its session entry.
func completesHandoff(pending, name string, entries []annotationutil.ValidationSessionEntry) bool {
	return pending == name && requestBootBound(entries, name)
}

func markNodeSessionEntryFailed(node *corev1.Node, validationRequestName string) (bool, error) {
	entries, err := annotationutil.ParseValidationSession(node.Annotations[annotationutil.ValidationSessionKey])
	if err != nil {
		return false, err
	}

	changed := false

	for i := range entries {
		if entries[i].Name == validationRequestName && !entries[i].Failed {
			entries[i].Failed = true
			changed = true
		}
	}

	if changed {
		annotation, err := annotationutil.MarshalValidationSession(entries)
		if err != nil {
			return false, err
		}

		node.Annotations[annotationutil.ValidationSessionKey] = annotation
	}

	if node.Annotations[annotationActiveValidationRequest] == validationRequestName {
		delete(node.Annotations, annotationActiveValidationRequest)

		changed = true
	}

	return changed, nil
}

func (r *ValidationRequestReconciler) releaseNodesFromFailedRequest(ctx context.Context,
	validationRequest *v1alpha1.ValidationRequest) error {
	for _, ns := range validationRequest.Spec.Nodes {
		err := r.patchNodeWithRetry(ctx, ns.Name, func(node *corev1.Node) (bool, error) {
			return markNodeSessionEntryFailed(node, validationRequest.Name)
		})
		if err != nil {
			return fmt.Errorf("mark node %q failed in session: %w", ns.Name, err)
		}
	}

	return nil
}

func (r *ValidationRequestReconciler) setActiveValidationRequest(ctx context.Context,
	nodeName, validationRequestName string) error {
	return r.patchNodeWithRetry(ctx, nodeName, func(node *corev1.Node) (bool, error) {
		if node.Annotations[annotationActiveValidationRequest] == validationRequestName {
			return false, nil
		}

		if node.Annotations == nil {
			node.Annotations = make(map[string]string)
		}

		node.Annotations[annotationActiveValidationRequest] = validationRequestName

		return true, nil
	})
}

func (r *ValidationRequestReconciler) fetchDeletedAndNotReadyNodes(ctx context.Context,
	g *v1alpha1.TestGroupStatus) ([]string, []string, error) {
	var deletedNodes, nodesFailingReadiness []string

	for _, nodeName := range g.Nodes {
		var node corev1.Node
		if err := r.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				deletedNodes = append(deletedNodes, nodeName)
				continue
			}

			return nil, nil, fmt.Errorf("get node %q: %w", nodeName, err)
		}

		failedCriteria, err := evaluateCriteria(ctx, r.Client, &node, r.Config.Validation.Spec.ReadinessCriteria,
			r.ReadinessPrograms, r.ResourceSliceWatch.Enabled)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to check node readiness: %w", err)
		}

		if len(failedCriteria) != 0 {
			nodesFailingReadiness = append(nodesFailingReadiness, nodeName)
		}
	}

	return deletedNodes, nodesFailingReadiness, nil
}

func (r *ValidationRequestReconciler) patchNodeWithRetry(ctx context.Context, nodeName string,
	mutate func(*corev1.Node) (changed bool, err error)) error {
	return kubeclient.RetryNodePatch(func() error {
		var node corev1.Node
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
			return client.IgnoreNotFound(err)
		}

		original := node.DeepCopy()

		changed, err := mutate(&node)
		if err != nil {
			return err
		}

		// Deriving the validation-state label here prevents us from needing to call reconcileValidationStateLabel
		// each time we modify either the active-validation-request or validation-session annotations.
		labelChanged, err := reconcileValidationStateLabel(&node)
		if err != nil {
			return err
		}

		changed = changed || labelChanged

		if !changed {
			return nil
		}

		patch, err := kubeclient.NodeMergePatch(original, &node)
		if err != nil {
			return fmt.Errorf("build merge patch for node %q: %w", nodeName, err)
		}

		if patch == nil {
			return nil
		}

		return r.Patch(ctx, &node, client.RawPatch(types.MergePatchType, patch))
	})
}

func requestBootBound(entries []annotationutil.ValidationSessionEntry, name string) bool {
	return slices.ContainsFunc(entries, func(e annotationutil.ValidationSessionEntry) bool {
		return e.Name == name && e.BootID != ""
	})
}

func supersededBy(e annotationutil.ValidationSessionEntry, tests []string, bootBound bool) bool {
	return tests != nil && e.Failed && (e.BootID == "" || bootBound) && sameTests(e.Tests, tests)
}

func removeSessionEntry(entries []annotationutil.ValidationSessionEntry, validationRequestName string,
	supersedeTests []string) (remaining []annotationutil.ValidationSessionEntry, sessionBecameEmpty bool) {
	bootBound := requestBootBound(entries, validationRequestName)
	for _, e := range entries {
		if e.Name == validationRequestName {
			continue
		}

		if supersededBy(e, supersedeTests, bootBound) {
			continue
		}

		remaining = append(remaining, e)
	}

	if len(remaining) != len(entries) && entriesAllowCordonRelease(entries) {
		// Keep authorization until every request has finished, independently of the current gate configuration.
		allowed := true
		for i := range remaining {
			remaining[i].CordonReleaseAllowed = &allowed
		}
	}

	return remaining, len(entries) > 0 && len(remaining) == 0
}

func applySchedulingGateRelease(node *corev1.Node, schedulingGate *v1alpha1.SchedulingGateConfig) bool {
	if schedulingGate == nil {
		return false
	}

	changed := false

	if schedulingGate.Cordon.Remove && node.Spec.Unschedulable {
		node.Spec.Unschedulable = false
		changed = true

		if len(schedulingGate.Cordon.LabelPrefix) != 0 {
			releaseCordonLabels(node, schedulingGate.Cordon.LabelPrefix)
		}
	}

	remainingTaints, taintsChanged := removeConfiguredTaints(node.Spec.Taints, schedulingGate.Taints)
	node.Spec.Taints = remainingTaints
	changed = changed || taintsChanged

	return changed
}

func releaseCordonLabels(node *corev1.Node, prefix string) {
	if node.Labels == nil {
		node.Labels = map[string]string{}
	}

	delete(node.Labels, labels.Key(prefix, labels.CordonedBySuffix))
	delete(node.Labels, labels.Key(prefix, labels.CordonedReasonSuffix))
	delete(node.Labels, labels.Key(prefix, labels.CordonedTimestampSuffix))

	node.Labels[labels.Key(prefix, labels.UncordonedBySuffix)] = labels.ServiceName
	node.Labels[labels.Key(prefix, labels.UncordonedTimestampSuffix)] = time.Now().UTC().Format(labels.TimestampFormat)
	node.Labels[labels.Key(prefix, labels.UncordonedReasonSuffix)] = uncordonReasonValidationSucceeded
}

func removeConfiguredTaints(taints []corev1.Taint, configuredTaints []v1alpha1.TaintConfig) ([]corev1.Taint, bool) {
	remaining := slices.DeleteFunc(slices.Clone(taints), func(t corev1.Taint) bool {
		return slices.ContainsFunc(configuredTaints, func(cfg v1alpha1.TaintConfig) bool {
			return cfg.Remove && taintMatches(t, cfg)
		})
	})

	return remaining, len(remaining) != len(taints)
}

func taintMatches(nodeTaint corev1.Taint, taintCfg v1alpha1.TaintConfig) bool {
	return nodeTaint.Key == taintCfg.Key &&
		nodeTaint.Value == taintCfg.Value &&
		nodeTaint.Effect == taintCfg.Effect
}

func sameTests(a, b []string) bool {
	sortedA := append([]string{}, a...)
	sortedB := append([]string{}, b...)

	sort.Strings(sortedA)
	sort.Strings(sortedB)

	return slices.Equal(sortedA, sortedB)
}
