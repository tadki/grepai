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
	var existingDoc yaml.Node
	if err := yaml.Unmarshal(existing, &existingDoc); err != nil {
		return nil, fmt.Errorf("failed to parse existing config: %w", err)
	}

	existingBody := documentBody(&existingDoc)
	if existingBody.Kind != yaml.MappingNode {
		return fresh, nil
	}

	var freshDoc yaml.Node
	if err := yaml.Unmarshal(fresh, &freshDoc); err != nil {
		return nil, fmt.Errorf("failed to parse marshaled config: %w", err)
	}

	mergeMappingNodes(existingBody, documentBody(&freshDoc))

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
func mergeMappingNodes(dst, src *yaml.Node) {
	for i := 0; i+1 < len(src.Content); i += 2 {
		key, value := src.Content[i], src.Content[i+1]
		if current := mappingValue(dst, key.Value); current != nil {
			mergeValueNodes(current, value)
			continue
		}
		dst.Content = append(dst.Content, key, value)
	}
}

// mappingValue returns the value node for key in a mapping node, or nil.
func mappingValue(m *yaml.Node, key string) *yaml.Node {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

// mergeValueNodes updates one dst value from its src counterpart.
func mergeValueNodes(dst, src *yaml.Node) {
	if bothKind(dst, src, yaml.MappingNode) {
		mergeMappingNodes(dst, src)
		return
	}
	if bothKind(dst, src, yaml.SequenceNode) {
		mergeSequenceNodes(dst, src)
		return
	}
	if yamlNodesEqual(dst, src) {
		return
	}
	if bothKind(dst, src, yaml.ScalarNode) {
		// Update in place so comments attached to the entry survive.
		dst.Value = src.Value
		dst.Tag = src.Tag
		dst.Style = src.Style
		return
	}
	*dst = *src
}

// bothKind reports whether dst and src are both of the given YAML kind.
func bothKind(dst, src *yaml.Node, kind yaml.Kind) bool {
	return dst.Kind == kind && src.Kind == kind
}

// mergeSequenceNodes overlays src's elements onto dst, both sequence nodes.
// The fresh order becomes the final order: each fresh element reuses the
// existing element it equals (so its comments survive), elements absent from
// fresh are dropped together with their comments, and fresh-only elements
// are appended in their fresh positions.
func mergeSequenceNodes(dst, src *yaml.Node) {
	merged := make([]*yaml.Node, 0, len(src.Content))
	reused := make([]bool, len(dst.Content))
	for _, srcItem := range src.Content {
		match := -1
		for i, dstItem := range dst.Content {
			if !reused[i] && yamlNodesEqual(dstItem, srcItem) {
				match = i
				break
			}
		}
		if match >= 0 {
			reused[match] = true
			merged = append(merged, dst.Content[match])
			continue
		}
		merged = append(merged, srcItem)
	}
	dst.Content = merged
}

// yamlNodesEqual reports semantic equality of two YAML value nodes. Equal
// values keep the existing node so its comments stay put. A node that will
// not decode is never treated as equal, so the fresh value replaces it.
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
