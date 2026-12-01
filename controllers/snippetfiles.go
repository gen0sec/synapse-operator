package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// The ConfigValid reasons of an agent whose spec.snippet cannot be read.
const (
	ReasonSnippetSourceNotFound = "SnippetSourceNotFound"
	ReasonSnippetKeyNotFound    = "SnippetKeyNotFound"
	ReasonSnippetTooLarge       = "SnippetTooLarge"
)

const (
	// snippetFileLimit is the size of a snippet file the operator accepts.
	// Synapse sets none; the files share the 1 MiB of the config Secret.
	snippetFileLimit = 256 << 10

	snippetSuffix = ".lua"
	// snippetStemLimit keeps a file name, which is a Secret key, under the
	// 253 characters a key may have.
	snippetStemLimit = 100
)

// snippetFileName names a snippet file after its phase, its place in the
// phase, its key and a hash of its content. A changed snippet is therefore a
// new name: files lists it, config.yaml changes with it, and the pods roll.
func snippetFileName(phase string, index int, key string, data []byte) string {
	stem := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		}
		return '_'
	}, strings.TrimSuffix(key, snippetSuffix))
	if stem == "" {
		stem = "_"
	}
	if len(stem) > snippetStemLimit {
		stem = stem[:snippetStemLimit]
	}
	sum := sha256.Sum256(data)
	return fmt.Sprintf("axon.%s.%d.%s.%s%s", phase, index, stem, hex.EncodeToString(sum[:])[:12], snippetSuffix)
}

// resolveSnippetFiles reads the ConfigMap of spec.snippet.flowByAxon, live,
// and returns the files to copy into the config Secret, in the order of the
// keys. A reason other than "" is something the user has to fix; an error is
// worth a retry.
func resolveSnippetFiles(ctx context.Context, configMaps client.Reader, agent *synapsev1alpha1.SynapseAgent) (files []agentRuleFile, reason, message string, err error) {
	if agent.Spec.Snippet == nil {
		return nil, "", "", nil
	}
	const at = "spec.snippet.flowByAxon"
	phase := agent.Spec.Snippet.FlowByAxon
	ref := phase.ConfigMapRef
	kind, name, data, reason, message, err := readRuleSource(ctx, ruleReaders{configMaps: configMaps},
		agent, synapsev1alpha1.AgentIDSRuleSource{ConfigMapRef: &ref})
	if err != nil {
		return nil, "", "", err
	}
	if reason != "" {
		return nil, ReasonSnippetSourceNotFound, at + ".configMapRef: " + message, nil
	}
	for i, k := range phase.Keys {
		content, ok := data[k]
		if !ok {
			return nil, ReasonSnippetKeyNotFound, fmt.Sprintf("%s.keys: %s %q has no key %q", at, kind, name, k), nil
		}
		if len(content) > snippetFileLimit {
			return nil, ReasonSnippetTooLarge, fmt.Sprintf("%s.keys: key %q is %d KiB, over the limit of %d KiB per snippet file",
				at, k, (len(content)+1023)>>10, snippetFileLimit>>10), nil
		}
		files = append(files, agentRuleFile{Name: snippetFileName("flow", i, k, content), Data: content})
	}
	return files, "", "", nil
}
