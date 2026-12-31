package controllers

import (
	"slices"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// ReasonInvalidVolumes is the ConfigValid reason of an agent or a proxy whose
// spec.volumes or spec.volumeMounts break a rule.
const ReasonInvalidVolumes = "InvalidVolumes"

// agentReservedVolumes are the volume names the operator always sets up.
// agentReservedVolumeNames adds the ones that depend on the spec.
var agentReservedVolumes = []string{"config", "data", "bpffs", "debugfs", "modules", "eve-log"}

// agentReservedPaths are the paths the operator mounts. A user mount may not
// equal, contain or sit inside one of them.
var agentReservedPaths = []string{
	agentConfigDir, agentDataDir, "/sys/fs/bpf", "/sys/kernel/debug", "/lib/modules", agentEveDir,
}

// agentReservedVolumeNames are the reserved names of an agent with this spec.
func agentReservedVolumeNames(spec *synapsev1alpha1.SynapseAgentSpec) []string {
	if agentBaselineOn(spec) {
		return append(slices.Clone(agentReservedVolumes), agentBaselineVolume)
	}
	return agentReservedVolumes
}

// agentReservedMountPaths are the reserved paths of an agent with this spec.
func agentReservedMountPaths(spec *synapsev1alpha1.SynapseAgentSpec) []string {
	if agentBaselineOn(spec) {
		return append(slices.Clone(agentReservedPaths), agentBaselineDir)
	}
	return agentReservedPaths
}

// validateAgentVolumes returns what is wrong with the user's volumes and
// mounts, or "" when they are fine.
func validateAgentVolumes(spec *synapsev1alpha1.SynapseAgentSpec) string {
	return validateVolumes(spec.Volumes, spec.VolumeMounts, agentReservedVolumeNames(spec), agentReservedMountPaths(spec))
}
