package config

import (
	"fmt"
	"reflect"

	"gopkg.in/yaml.v3"
)

// mergePreservingComments overlays the freshly marshaled config onto the
// existing document so every comment survives a Save into an existing file.
// Keys present on both sides keep their position and comments (nested
// mappings merge recursively, scalars update in place, unchanged values keep
// the original node untouched); keys only in the fresh config are appended;
// keys only in the existing document — legacy or unknown — are left alone.
// A target that does not parse as a mapping falls back to the plain fresh
// bytes.
func mergePreservingComments(existing, fresh []byte) ([]byte, error) {
	var existingDoc, freshDoc yaml.Node
	if err := yaml.Unmarshal(existing, &existingDoc); err != nil {
		return nil, fmt.Errorf("failed to parse existing config: %w", err)
	}
	if err := yaml.Unmarshal(fresh, &freshDoc); err != nil {
		return nil, fmt.Errorf("failed to parse marshaled config: %w", err)
	}

	existingBody := documentBody(&existingDoc)
	freshBody := documentBody(&freshDoc)
	if existingBody.Kind != yaml.MappingNode || freshBody.Kind != yaml.MappingNode {
		return fresh, nil
	}

	if err := mergeMappingNodes(existingBody, freshBody); err != nil {
		return nil, err
	}

	merged, err := yaml.Marshal(&existingDoc)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal merged config: %w", err)
	}
	return merged, nil
}

// documentBody unwraps a parsed YAML document to its root content node.
func documentBody(n *yaml.Node) *yaml.Node {
	if n.Kind == yaml.DocumentNode && len(n.Content) > 0 {
		return n.Content[0]
	}
	return n
}

// mergeMappingNodes overlays src's key/value pairs onto dst, both mapping
// nodes.
func mergeMappingNodes(dst, src *yaml.Node) error {
	for i := 0; i+1 < len(src.Content); i += 2 {
		key, value := src.Content[i], src.Content[i+1]
		if current := mappingValue(dst, key.Value); current != nil {
			if err := mergeValueNodes(current, value); err != nil {
				return err
			}
			continue
		}
		dst.Content = append(dst.Content, key, value)
	}
	return nil
}

// mappingValue returns the value node for key in a mapping node, or nil.
func mappingValue(m *yaml.Node, key string) *yaml.Node {
	if m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

// mergeValueNodes updates one dst value from its src counterpart.
func mergeValueNodes(dst, src *yaml.Node) error {
	if dst.Kind == yaml.MappingNode && src.Kind == yaml.MappingNode {
		return mergeMappingNodes(dst, src)
	}
	if yamlNodesEqual(dst, src) {
		return nil
	}
	if dst.Kind == yaml.ScalarNode && src.Kind == yaml.ScalarNode {
		// Update in place so comments attached to the entry survive.
		dst.Value = src.Value
		dst.Tag = src.Tag
		dst.Style = src.Style
		return nil
	}
	*dst = *src
	return nil
}

// yamlNodesEqual reports semantic equality of two YAML value nodes. Equal
// values keep the existing node so its comments stay put.
func yamlNodesEqual(a, b *yaml.Node) bool {
	var av, bv any
	if err := a.Decode(&av); err != nil {
		return false
	}
	if err := b.Decode(&bv); err != nil {
		return false
	}
	return reflect.DeepEqual(av, bv)
}
