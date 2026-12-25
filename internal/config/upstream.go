package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

// UpstreamProxy is a saved endpoint snapshot. It never inherits another node's
// upstream, so selecting an existing node cannot create an implicit dependency.
type UpstreamProxy struct {
	URI            string `yaml:"uri,omitempty" json:"uri,omitempty"`
	Name           string `yaml:"name,omitempty" json:"name,omitempty"`
	SourceNodeID   string `yaml:"source_node_id,omitempty" json:"source_node_id,omitempty"`
	SkipCertVerify bool   `yaml:"skip_cert_verify,omitempty" json:"skip_cert_verify"`
	Disabled       bool   `yaml:"disabled,omitempty" json:"disabled,omitempty"`
}

type UpstreamSettings struct {
	Nodes         map[string]UpstreamProxy `yaml:"nodes,omitempty" json:"nodes,omitempty"`
	Subscriptions map[string]UpstreamProxy `yaml:"subscriptions,omitempty" json:"subscriptions,omitempty"`
}

func (u UpstreamSettings) Clone() UpstreamSettings {
	clone := UpstreamSettings{Nodes: make(map[string]UpstreamProxy, len(u.Nodes)), Subscriptions: make(map[string]UpstreamProxy, len(u.Subscriptions))}
	for k, v := range u.Nodes {
		clone.Nodes[k] = v
	}
	for k, v := range u.Subscriptions {
		clone.Subscriptions[k] = v
	}
	return clone
}

// EffectiveUpstream resolves node override > subscription > direct. A disabled
// override explicitly opts a node out of its subscription's upstream.
func (c *Config) EffectiveUpstream(node NodeConfig) (UpstreamProxy, string) {
	if c == nil {
		return UpstreamProxy{}, ""
	}
	if len(c.Upstreams.Nodes) > 0 {
		if u, ok := c.Upstreams.Nodes[node.StateID()]; ok {
			return u, "node"
		}
	}
	if u, ok := c.Upstreams.Subscriptions[strings.TrimSpace(node.SubscriptionURL)]; ok {
		return u, "subscription"
	}
	return UpstreamProxy{}, ""
}

func (u UpstreamProxy) Fingerprint() string {
	if u.Disabled || strings.TrimSpace(u.URI) == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%t", StableNodeKey(u.URI), u.SkipCertVerify)))
	return hex.EncodeToString(sum[:])
}

func (u UpstreamProxy) Validate() error {
	if u.Disabled {
		return nil
	}
	if !IsProxyURI(strings.TrimSpace(u.URI)) {
		return errors.New("请输入完整的前置代理 URI（如 http://用户:密码@主机:端口 或 socks5://主机:端口）")
	}
	if len(u.URI) > 16384 {
		return errors.New("前置代理 URI 过长")
	}
	return nil
}

func (c *Config) ValidateUpstreams() error {
	if len(c.Upstreams.Nodes)+len(c.Upstreams.Subscriptions) == 0 {
		return nil
	}
	for _, list := range []map[string]UpstreamProxy{c.Upstreams.Nodes, c.Upstreams.Subscriptions} {
		for key, u := range list {
			if strings.TrimSpace(key) == "" {
				return errors.New("前置代理配置缺少节点或订阅标识")
			}
			if err := u.Validate(); err != nil {
				return err
			}
		}
	}
	for _, node := range c.Nodes {
		u, err := c.RoutingUpstream(node)
		if err != nil {
			return err
		}
		if u.Fingerprint() != "" && StableNodeKey(u.URI) == node.NodeKey() {
			return fmt.Errorf("节点 %q 不能使用自身作为前置代理", node.Name)
		}
	}
	return nil
}

// RoutingUpstream rejects an ambiguous legacy cache before any connection is made.
func (c *Config) RoutingUpstream(node NodeConfig) (UpstreamProxy, error) {
	u, source := c.EffectiveUpstream(node)
	if source == "" && node.Source == NodeSourceSubscription && node.SubscriptionURL == "" {
		for _, url := range c.ActiveSubscriptions() {
			if c.Upstreams.Subscriptions[url].Fingerprint() != "" {
				return UpstreamProxy{}, fmt.Errorf("旧缓存中的节点 %q 缺少订阅归属，请先刷新订阅以应用前置代理", node.Name)
			}
		}
	}
	return u, nil
}

// RedactProxyError removes inline endpoint credentials from diagnostic output.
func RedactProxyError(err error, endpoints ...string) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	for _, raw := range endpoints {
		if raw == "" {
			continue
		}
		message = strings.ReplaceAll(message, raw, "[代理地址]")
		if u, e := url.Parse(raw); e == nil && u.User != nil {
			if password, ok := u.User.Password(); ok && password != "" {
				message = strings.ReplaceAll(message, password, "***")
			}
			message = strings.ReplaceAll(message, u.User.String()+"@", "***@")
		}
	}
	return message
}

var settingsWriteMu sync.RWMutex

// SaveUpstreams updates only routing policy. Ordinary SaveSettings deliberately
// preserves this field because subscription managers may hold older snapshots.
func (c *Config) SaveUpstreams() error {
	return c.saveRoutingFields(false)
}

// LoadUpstreams reads policy without normalizing nodes or opening the database.
func LoadUpstreams(path string) (UpstreamSettings, error) {
	settingsWriteMu.RLock()
	defer settingsWriteMu.RUnlock()
	data, err := os.ReadFile(path)
	if err != nil {
		return UpstreamSettings{}, err
	}
	var saved struct {
		Upstreams UpstreamSettings `yaml:"upstreams"`
	}
	if err := yaml.Unmarshal(data, &saved); err != nil {
		return UpstreamSettings{}, err
	}
	return saved.Upstreams.Clone(), nil
}

// SaveSubscriptionRouting updates fields participating in the subscription
// transaction while preserving unrelated settings and background updates.
func (c *Config) SaveSubscriptionRouting() error {
	return c.saveRoutingFields(true)
}

// Update just the owned YAML keys. Marshaling a zero-valued Config would
// materialize omitted settings (notably skip_cert_verify) with new values.
func (c *Config) saveRoutingFields(membership bool) error {
	settingsWriteMu.Lock()
	defer settingsWriteMu.Unlock()
	if c == nil || c.filePath == "" {
		return errors.New("项目配置文件路径未知")
	}
	data, err := os.ReadFile(c.filePath)
	if err != nil {
		return err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return err
	}
	if len(doc.Content) == 0 {
		doc = yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{{Kind: yaml.MappingNode}}}
	}
	mapping := doc.Content[0]
	if mapping.Kind != yaml.MappingNode {
		return errors.New("项目配置必须是 YAML 映射")
	}
	set := func(key string, value any, omit bool) error {
		for i := 0; i < len(mapping.Content); i += 2 {
			if mapping.Content[i].Value != key {
				continue
			}
			if omit {
				mapping.Content = append(mapping.Content[:i], mapping.Content[i+2:]...)
				return nil
			}
			return mapping.Content[i+1].Encode(value)
		}
		if !omit {
			var field yaml.Node
			if err := field.Encode(value); err != nil {
				return err
			}
			mapping.Content = append(mapping.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: key, Tag: "!!str"}, &field)
		}
		return nil
	}
	if err := set("upstreams", c.Upstreams, len(c.Upstreams.Nodes)+len(c.Upstreams.Subscriptions) == 0); err != nil {
		return err
	}
	if membership {
		if err := set("selected_subscriptions", c.SelectedSubscriptions, len(c.SelectedSubscriptions) == 0); err != nil {
			return err
		}
		if err := set("excluded_subscriptions", c.ExcludedSubscriptions, len(c.ExcludedSubscriptions) == 0); err != nil {
			return err
		}
		if err := set("subscription_priority_overrides", c.SubscriptionPriorityOverrides, len(c.SubscriptionPriorityOverrides) == 0); err != nil {
			return err
		}
	}
	encoded, err := yaml.Marshal(&doc)
	if err != nil {
		return err
	}
	return writeFileWithLock(c.filePath, encoded, 0o600)
}
