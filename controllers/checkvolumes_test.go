package controllers

import (
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestMirrorVolumes(t *testing.T) {
	configMap := rulesConfigMapVolume("cm")
	secret := corev1.Volume{Name: "secret", VolumeSource: corev1.VolumeSource{
		Secret: &corev1.SecretVolumeSource{SecretName: "s"},
	}}
	hostPath := corev1.Volume{Name: "host", VolumeSource: corev1.VolumeSource{
		HostPath: &corev1.HostPathVolumeSource{Path: "/run/example"},
	}}
	projected := func(sources ...corev1.VolumeProjection) corev1.Volume {
		return corev1.Volume{Name: "proj", VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{Sources: sources},
		}}
	}
	fromConfigMap := corev1.VolumeProjection{ConfigMap: &corev1.ConfigMapProjection{}}
	fromSecret := corev1.VolumeProjection{Secret: &corev1.SecretProjection{}}
	fromDownwardAPI := corev1.VolumeProjection{DownwardAPI: &corev1.DownwardAPIProjection{}}
	fromToken := corev1.VolumeProjection{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token"}}
	mount := func(name, p string) corev1.VolumeMount { return corev1.VolumeMount{Name: name, MountPath: p} }
	readOnly := func(name, p string) corev1.VolumeMount {
		return corev1.VolumeMount{Name: name, MountPath: p, ReadOnly: true}
	}

	cases := []struct {
		name           string
		volumes        []corev1.Volume
		mounts         []corev1.VolumeMount
		wantVolumes    []corev1.Volume
		wantMounts     []corev1.VolumeMount
		wantUnmirrored []string
	}{
		{name: "none"},
		{name: "config map", volumes: []corev1.Volume{configMap}, mounts: []corev1.VolumeMount{mount("cm", "/mnt/cm")},
			wantVolumes: []corev1.Volume{configMap}, wantMounts: []corev1.VolumeMount{readOnly("cm", "/mnt/cm")}},
		{name: "secret", volumes: []corev1.Volume{secret}, mounts: []corev1.VolumeMount{mount("secret", "/mnt/s")},
			wantVolumes: []corev1.Volume{secret}, wantMounts: []corev1.VolumeMount{readOnly("secret", "/mnt/s")}},
		{name: "projected whole",
			volumes:     []corev1.Volume{projected(fromConfigMap, fromSecret, fromDownwardAPI)},
			mounts:      []corev1.VolumeMount{mount("proj", "/mnt/p")},
			wantVolumes: []corev1.Volume{projected(fromConfigMap, fromSecret, fromDownwardAPI)},
			wantMounts:  []corev1.VolumeMount{readOnly("proj", "/mnt/p")}},
		{name: "projected partial",
			volumes:        []corev1.Volume{projected(fromConfigMap, fromToken)},
			mounts:         []corev1.VolumeMount{mount("proj", "/mnt/p")},
			wantVolumes:    []corev1.Volume{projected(fromConfigMap)},
			wantMounts:     []corev1.VolumeMount{readOnly("proj", "/mnt/p")},
			wantUnmirrored: []string{"proj"}},
		{name: "projected with nothing to mirror",
			volumes:        []corev1.Volume{projected(fromToken)},
			mounts:         []corev1.VolumeMount{mount("proj", "/mnt/p")},
			wantUnmirrored: []string{"proj"}},
		{name: "mounted host path", volumes: []corev1.Volume{hostPath}, mounts: []corev1.VolumeMount{mount("host", "/run/example")},
			wantUnmirrored: []string{"host"}},
		{name: "unmounted host path", volumes: []corev1.Volume{hostPath}},
		{name: "mounts keep their order and are read-only",
			volumes:     []corev1.Volume{configMap, secret},
			mounts:      []corev1.VolumeMount{mount("secret", "/mnt/s"), mount("cm", "/mnt/one"), readOnly("cm", "/mnt/two")},
			wantVolumes: []corev1.Volume{configMap, secret},
			wantMounts:  []corev1.VolumeMount{readOnly("secret", "/mnt/s"), readOnly("cm", "/mnt/one"), readOnly("cm", "/mnt/two")}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			volumes, mounts, unmirrored := mirrorVolumes(c.volumes, c.mounts)
			// DeepEqual tells nil from empty, and so does the check key.
			if !reflect.DeepEqual(volumes, c.wantVolumes) {
				t.Errorf("volumes = %#v, want %#v", volumes, c.wantVolumes)
			}
			if !reflect.DeepEqual(mounts, c.wantMounts) {
				t.Errorf("mounts = %#v, want %#v", mounts, c.wantMounts)
			}
			if !reflect.DeepEqual(unmirrored, c.wantUnmirrored) {
				t.Errorf("unmirrored = %#v, want %#v", unmirrored, c.wantUnmirrored)
			}
		})
	}

	t.Run("the input is left alone", func(t *testing.T) {
		volumes := []corev1.Volume{projected(fromConfigMap, fromToken)}
		mounts := []corev1.VolumeMount{mount("proj", "/mnt/p")}
		mirrorVolumes(volumes, mounts)
		if n := len(volumes[0].Projected.Sources); n != 2 || mounts[0].ReadOnly {
			t.Errorf("input changed: %d sources, readOnly %v", n, mounts[0].ReadOnly)
		}
	})
}

func TestValidateVolumes(t *testing.T) {
	volumes := []corev1.Volume{emptyDirVolume("extra")}
	mounts := []corev1.VolumeMount{{Name: "extra", MountPath: "/opt/app/sub"}}

	cases := []struct {
		name                 string
		reservedNames, paths []string
		want                 string // "" means valid; else a substring of the message
	}{
		{name: "nothing reserved"},
		{name: "other names and paths reserved", reservedNames: []string{"config"}, paths: []string{"/etc/app"}},
		{name: "name reserved", reservedNames: []string{"config", "extra"}, want: `"extra"`},
		{name: "path reserved", paths: []string{"/etc/app", "/opt/app"}, want: "/opt/app"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := validateVolumes(volumes, mounts, c.reservedNames, c.paths)
			if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}
