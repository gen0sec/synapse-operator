package controllers

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// minCaptchaJWTSecretLength is the fewest characters of a JWT secret. Every
// visitor gets a token signed with it, so a short one can be guessed offline.
const minCaptchaJWTSecretLength = 32

// ProxyCaptchaSecrets are the captcha values read from Secrets.
type ProxyCaptchaSecrets struct {
	SiteKey, SecretKey, JWTSecret string
}

var captchaPath = field.NewPath("spec", "captcha")

// captchaOwnedConfigKeys are what spec.captcha writes, and what would override
// or drop it: a file beats the key it stands for, and enabled: false drops the
// keys.
var captchaOwnedConfigKeys = func() (keys []ownedConfigKey) {
	for _, name := range []string{
		"enabled", "provider", "site_key", "secret_key", "jwt_secret", "secret_key_file", "jwt_secret_file",
	} {
		keys = append(keys, ownedConfigKey{"proxy.captcha." + name, "use spec.captcha instead, or unset it"})
	}
	return keys
}()

// resolveProxyCaptcha reads the captcha keys that come from a Secret. A reason
// and message mean the spec cannot be rendered.
func resolveProxyCaptcha(ctx context.Context, c client.Reader, namespace string, captcha *synapsev1alpha1.ProxyCaptchaSpec) (values ProxyCaptchaSecrets, reason, message string, err error) {
	if captcha == nil {
		return values, "", "", nil
	}
	for _, k := range []struct {
		name string
		ref  *synapsev1alpha1.SecretKeyReference
		into *string
	}{
		{"siteKeySecretRef", captcha.SiteKeySecretRef, &values.SiteKey},
		{"secretKeySecretRef", captcha.SecretKeySecretRef, &values.SecretKey},
		{"jwtSecretSecretRef", captcha.JWTSecretSecretRef, &values.JWTSecret},
	} {
		if k.ref == nil {
			continue
		}
		*k.into, reason, message, err = resolveSecretKey(ctx, c, namespace, k.ref, captchaPath.Child(k.name).String())
		if err != nil || reason != "" {
			return ProxyCaptchaSecrets{}, reason, message, err
		}
	}
	return values, "", "", nil
}

// proxyCaptchaSecretNames are the Secrets spec.captcha reads.
func proxyCaptchaSecretNames(captcha *synapsev1alpha1.ProxyCaptchaSpec) []string {
	if captcha == nil {
		return nil
	}
	var names []string
	for _, ref := range []*synapsev1alpha1.SecretKeyReference{
		captcha.SecretKeySecretRef, captcha.JWTSecretSecretRef, captcha.SiteKeySecretRef,
	} {
		if ref != nil {
			names = append(names, ref.Name)
		}
	}
	return names
}

// fetchesCaptchaKeys reports a gen0sec captcha without keys: Synapse fetches
// them with platform.api_key.
func fetchesCaptchaKeys(captcha *synapsev1alpha1.ProxyCaptchaSpec) bool {
	return captcha.Provider == "gen0sec" && captcha.SiteKey == "" && captcha.SiteKeySecretRef == nil &&
		captcha.SecretKeySecretRef == nil && captcha.JWTSecretSecretRef == nil
}

// captchaConfig checks spec.captcha against spec.config and returns the keys
// as they are rendered. Surrounding whitespace is a file's line break, not
// part of a key. An error never repeats a value.
func captchaConfig(captcha *synapsev1alpha1.ProxyCaptchaSpec, secrets ProxyCaptchaSecrets, raw map[string]any, specPath *field.Path) (ProxyCaptchaSecrets, field.ErrorList) {
	if captcha == nil {
		return ProxyCaptchaSecrets{}, nil
	}
	owned := captchaOwnedConfigKeys
	if captcha.BaseURL != "" {
		owned = append(slices.Clip(owned), ownedConfigKey{"proxy.captcha.base_url", "use spec.captcha.baseURL instead, or unset it"})
	}
	errs := checkOwnedConfigKeysIn(owned, raw, specPath.Child("config"))
	if fetchesCaptchaKeys(captcha) {
		// Synapse refuses to start if it cannot ask the platform for the keys.
		platform := nestedMap(raw, "platform")
		at := specPath.Child("config", "platform")
		if platform["enabled"] == false {
			errs = append(errs, field.Forbidden(at.Child("enabled"),
				"MUST NOT be false: Synapse fetches the captcha keys from the platform"))
		}
		if platform["base_url"] == "" {
			errs = append(errs, field.Forbidden(at.Child("base_url"),
				"MUST NOT be empty: Synapse fetches the captcha keys from the platform"))
		}
		return ProxyCaptchaSecrets{}, errs
	}

	check := func(value string, at *field.Path) string {
		value = strings.TrimSpace(value)
		switch {
		case value == "":
			errs = append(errs, field.Invalid(at, "", "the value is empty"))
		// U+2028 and U+2029 break a line without being control characters.
		case !isHeaderValue(value) || strings.ContainsAny(value, "\t\u2028\u2029"):
			errs = append(errs, field.Invalid(at, "<redacted>", "the value holds line breaks or control characters, or is not text"))
		}
		return value
	}
	var keys ProxyCaptchaSecrets
	if captcha.SiteKeySecretRef != nil {
		keys.SiteKey = check(secrets.SiteKey, captchaPath.Child("siteKeySecretRef"))
	} else {
		keys.SiteKey = check(captcha.SiteKey, captchaPath.Child("siteKey"))
	}
	keys.SecretKey = check(secrets.SecretKey, captchaPath.Child("secretKeySecretRef"))

	at, before := captchaPath.Child("jwtSecretSecretRef"), len(errs)
	keys.JWTSecret = check(secrets.JWTSecret, at)
	if len(errs) == before && utf8.RuneCountInString(keys.JWTSecret) < minCaptchaJWTSecretLength {
		errs = append(errs, field.Invalid(at, "<redacted>",
			fmt.Sprintf("must be at least %d characters", minCaptchaJWTSecretLength)))
	}
	return keys, errs
}

// setCaptchaConfig writes what captcha and its keys set.
func setCaptchaConfig(cfg map[string]any, captcha *synapsev1alpha1.ProxyCaptchaSpec, keys ProxyCaptchaSecrets) {
	if captcha == nil {
		return
	}
	setConfig(cfg, "proxy.captcha.provider", captcha.Provider)
	if captcha.BaseURL != "" {
		setConfig(cfg, "proxy.captcha.base_url", captcha.BaseURL)
	}
	if fetchesCaptchaKeys(captcha) {
		return
	}
	setConfig(cfg, "proxy.captcha.site_key", keys.SiteKey)
	setConfig(cfg, "proxy.captcha.secret_key", keys.SecretKey)
	setConfig(cfg, "proxy.captcha.jwt_secret", keys.JWTSecret)
}
