package controllers

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"

	corev1 "k8s.io/api/core/v1"
)

// validateVolumes returns what is wrong with the user's volumes and mounts,
// or "" when they are fine. The operator's own names and paths are reserved.
func validateVolumes(volumes []corev1.Volume, mounts []corev1.VolumeMount, reservedNames, reservedPaths []string) string {
	declared := make(map[string]bool, len(volumes))
	for _, v := range volumes {
		for _, r := range reservedNames {
			if v.Name == r {
				return fmt.Sprintf("spec.volumes: the name %q is used by the operator", v.Name)
			}
		}
		if errs := validation.IsDNS1123Label(v.Name); len(errs) > 0 {
			return fmt.Sprintf("spec.volumes: the name %q is not valid: %s", v.Name, errs[0])
		}
		if n := volumeSources(v.VolumeSource); n != 1 {
			return fmt.Sprintf("spec.volumes: %q sets %d volume sources, want exactly 1", v.Name, n)
		}
		declared[v.Name] = true
	}
	for _, m := range mounts {
		if !declared[m.Name] {
			return fmt.Sprintf("spec.volumeMounts: %q names no volume of spec.volumes", m.Name)
		}
		if m.SubPath != "" || m.SubPathExpr != "" {
			field := "subPath"
			if m.SubPath == "" {
				field = "subPathExpr"
			}
			return fmt.Sprintf("spec.volumeMounts: %q sets %s, which is not supported: kubelet does not refresh such a mount", m.Name, field)
		}
		if !path.IsAbs(m.MountPath) {
			return fmt.Sprintf("spec.volumeMounts: %q has mountPath %q, which is not an absolute path", m.Name, m.MountPath)
		}
		p := path.Clean(m.MountPath)
		for _, r := range reservedPaths {
			if pathsOverlap(p, r) {
				return fmt.Sprintf("spec.volumeMounts: %q mounts at %q, which overlaps %s of the operator", m.Name, m.MountPath, r)
			}
		}
	}
	return ""
}

// mirrorVolumes is what a config check can mount of the user's volumes: the
// ConfigMaps, the Secrets, and the projections of those and of the downward
// API, all read-only. A mounted volume that is left out, in full or in part,
// is named in unmirrored. The results are nil when empty, and the check key
// depends on that.
func mirrorVolumes(volumes []corev1.Volume, mounts []corev1.VolumeMount) (mirrored []corev1.Volume, mirroredMounts []corev1.VolumeMount, unmirrored []string) {
	whole := map[string]bool{}   // mirrored as the user wrote it
	partial := map[string]bool{} // mirrored without some sources
	for _, v := range volumes {
		switch {
		case v.ConfigMap != nil || v.Secret != nil:
			mirrored = append(mirrored, v)
			whole[v.Name] = true
		case v.Projected != nil:
			p := v.Projected.DeepCopy()
			p.Sources = slices.DeleteFunc(p.Sources, func(src corev1.VolumeProjection) bool {
				return src.ConfigMap == nil && src.Secret == nil && src.DownwardAPI == nil
			})
			if len(p.Sources) == len(v.Projected.Sources) {
				mirrored = append(mirrored, v)
				whole[v.Name] = true
			} else if len(p.Sources) > 0 {
				v.Projected = p
				mirrored = append(mirrored, v)
				partial[v.Name] = true
			}
		}
	}
	for _, m := range mounts {
		if whole[m.Name] || partial[m.Name] {
			m.ReadOnly = true
			// Only a privileged container may have it, which the check's is not.
			if m.MountPropagation != nil && *m.MountPropagation == corev1.MountPropagationBidirectional {
				m.MountPropagation = nil
			}
			mirroredMounts = append(mirroredMounts, m)
		}
	}
	for _, v := range volumes {
		mounted := slices.ContainsFunc(mounts, func(m corev1.VolumeMount) bool { return m.Name == v.Name })
		if mounted && !whole[v.Name] {
			unmirrored = append(unmirrored, v.Name)
		}
	}
	return mirrored, mirroredMounts, unmirrored
}

// checkMountsHash identifies what the check mounts, and what it cannot.
func checkMountsHash(volumes []corev1.Volume, mounts []corev1.VolumeMount, unmirrored []string) string {
	raw, err := json.Marshal(struct {
		Volumes    []corev1.Volume
		Mounts     []corev1.VolumeMount
		Unmirrored []string
	}{volumes, mounts, unmirrored})
	if err != nil {
		return "unhashable"
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// pathsOverlap is true when a and b are the same clean path, or one lies
// inside the other.
func pathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, strings.TrimSuffix(b, "/")+"/") || strings.HasPrefix(b, strings.TrimSuffix(a, "/")+"/")
}

// volumeSources counts the sources a volume sets. Every field of
// VolumeSource is a pointer with omitempty, so the JSON form holds the set ones.
func volumeSources(src corev1.VolumeSource) int {
	raw, err := json.Marshal(src)
	if err != nil {
		return 0
	}
	var set map[string]json.RawMessage
	if err := json.Unmarshal(raw, &set); err != nil {
		return 0
	}
	return len(set)
}
