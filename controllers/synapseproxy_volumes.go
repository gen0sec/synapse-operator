package controllers

import (
	"path"
	"slices"

	corev1 "k8s.io/api/core/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// The volume names and mount paths a user's volumes must not take.
// cert-names is a volume of the routes and tenant checks only.
var (
	proxyReservedVolumes = []string{"config", "upstreams", "certs", "sticky-key", "data", "cert-names"}
	proxyReservedPaths   = []string{proxyConfigDir, path.Dir(proxyUpstreamsFile), proxyCertsDir, proxyStickyDir, proxyDataDir}
)

func validateProxyVolumes(spec *synapsev1alpha1.SynapseProxySpec) string {
	return validateVolumes(spec.Volumes, spec.VolumeMounts, proxyReservedVolumes, proxyReservedPaths)
}

// proxyCheckMounts is what a check gets of the user's volumes, and the suffix
// of the check's key. All are empty without user volumes. Refused volumes are
// not mirrored: no Pod could be made from them.
func proxyCheckMounts(spec *synapsev1alpha1.SynapseProxySpec) (volumes []corev1.Volume, mounts []corev1.VolumeMount, unmirrored []string, suffix string) {
	if len(spec.Volumes)+len(spec.VolumeMounts) == 0 {
		return nil, nil, nil, ""
	}
	if validateProxyVolumes(spec) == "" {
		volumes, mounts, unmirrored = mirrorVolumes(spec.Volumes, spec.VolumeMounts)
	} else {
		for _, m := range spec.VolumeMounts {
			if !slices.Contains(unmirrored, m.Name) {
				unmirrored = append(unmirrored, m.Name)
			}
		}
	}
	return volumes, mounts, unmirrored, "/" + checkMountsHash(volumes, mounts, unmirrored)
}
