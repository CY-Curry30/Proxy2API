package builder

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"Proxy2API/internal/config"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
)

// BuildProxyOutbound is shared by the runtime and the isolated connectivity test.
func BuildProxyOutbound(tag, uri string, skipCertVerify bool) (out option.Outbound, err error) {
	// Legacy URI decoders assume required credentials exist.
	defer func() {
		if recover() != nil {
			out = option.Outbound{}
			err = fmt.Errorf("代理 URI 缺少必填参数或格式无效")
		}
	}()
	return buildNodeOutbound(tag, strings.TrimSpace(uri), skipCertVerify)
}

func upstreamTag(u config.UpstreamProxy) string { return "__upstream_" + u.Fingerprint() }

func upstreamTCPOnly(u config.UpstreamProxy) bool {
	raw := strings.ToLower(strings.TrimSpace(u.URI))
	return strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://")
}

func sameProxyServer(a, b option.Outbound) bool {
	aw, aok := a.Options.(option.ServerOptionsWrapper)
	bw, bok := b.Options.(option.ServerOptionsWrapper)
	if !aok || !bok {
		return false
	}
	av, bv := aw.TakeServerOptions(), bw.TakeServerOptions()
	return strings.EqualFold(strings.TrimSuffix(av.Server, "."), strings.TrimSuffix(bv.Server, ".")) && av.ServerPort == bv.ServerPort
}

// ValidateUpstreams runs even without currently cached subscription nodes.
// Invalid mandatory upstreams must fail closed, including after a refresh.
func ValidateUpstreams(cfg *config.Config) error {
	if len(cfg.Upstreams.Nodes)+len(cfg.Upstreams.Subscriptions) == 0 {
		return nil
	}
	if err := cfg.ValidateUpstreams(); err != nil {
		return err
	}
	proxies, err := buildUpstreamOutbounds(cfg)
	if err != nil {
		return err
	}
	byTag := make(map[string]option.Outbound, len(proxies))
	for _, proxy := range proxies {
		byTag[proxy.Tag] = proxy
	}
	for _, node := range cfg.Nodes {
		u, _ := cfg.EffectiveUpstream(node)
		if u.Fingerprint() == "" {
			continue
		}
		ob, err := BuildProxyOutbound("validate", node.URI, cfg.SkipCertVerify)
		if err != nil {
			return fmt.Errorf("链路目标 %q 无法构建: %s", node.Name, config.RedactProxyError(err, node.URI))
		}
		if sameProxyServer(ob, byTag[upstreamTag(u)]) {
			return fmt.Errorf("节点 %q 的前置代理不能指向目标节点自身", node.Name)
		}
		if upstreamTCPOnly(u) && (ob.Type == C.TypeHysteria || ob.Type == C.TypeHysteria2 || ob.Type == C.TypeTUIC) {
			return fmt.Errorf("节点 %q 使用 UDP 传输，不能经 HTTP/HTTPS 前置代理连接，请选择支持 UDP 的前置", node.Name)
		}
		if _, ok := ob.Options.(option.DialerOptionsWrapper); !ok {
			return fmt.Errorf("节点 %q 不支持前置拨号", node.Name)
		}
	}
	return nil
}

func buildUpstreamOutbounds(cfg *config.Config) ([]option.Outbound, error) {
	seen := make(map[string]bool)
	var result []option.Outbound
	for _, list := range []map[string]config.UpstreamProxy{cfg.Upstreams.Nodes, cfg.Upstreams.Subscriptions} {
		for _, u := range list {
			if u.Disabled {
				continue
			}
			if err := u.Validate(); err != nil {
				return nil, err
			}
			tag := upstreamTag(u)
			if seen[tag] {
				continue
			}
			ob, err := BuildProxyOutbound(tag, u.URI, u.SkipCertVerify)
			if err != nil {
				return nil, fmt.Errorf("前置代理配置无效: %s", config.RedactProxyError(err, u.URI))
			}
			// The first hop is always a standalone endpoint; it cannot inherit a
			// configured node's detour, and is never added to the business member pool.
			result = append(result, ob)
			seen[tag] = true
		}
	}
	return result, nil
}

// RejectLocalProxyLoop rejects managed listeners, but permits unrelated local
// proxies. Callers pass every project's reserved ports to cover cross-project loops.
func RejectLocalProxyLoop(u config.UpstreamProxy, reserved map[uint16]struct{}) error {
	if u.Disabled {
		return nil
	}
	ob, err := BuildProxyOutbound("validate", u.URI, u.SkipCertVerify)
	if err != nil {
		return fmt.Errorf("前置代理配置无效: %s", config.RedactProxyError(err, u.URI))
	}
	wrapper, ok := ob.Options.(option.ServerOptionsWrapper)
	if !ok {
		return nil
	}
	server := wrapper.TakeServerOptions()
	if _, found := reserved[server.ServerPort]; !found {
		return nil
	}
	host := strings.Trim(strings.ToLower(server.Server), "[]")
	local := host == "localhost" || host == "localhost." || host == "0.0.0.0" || host == "::"
	ips := []net.IP{net.ParseIP(host)}
	if ips[0] == nil && !local {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resolved, resolveErr := net.DefaultResolver.LookupIPAddr(ctx, host)
		if resolveErr != nil {
			return fmt.Errorf("无法验证前置代理是否指向本系统监听端口: %s", config.RedactProxyError(resolveErr, u.URI))
		}
		ips = nil
		for _, addr := range resolved {
			ips = append(ips, addr.IP)
		}
	}
	for _, ip := range ips {
		if ip == nil {
			continue
		}
		local = local || ip.IsLoopback() || ip.IsUnspecified()
		if addrs, e := net.InterfaceAddrs(); e == nil {
			for _, addr := range addrs {
				if localIP, _, e := net.ParseCIDR(addr.String()); e == nil && localIP.Equal(ip) {
					local = true
				}
			}
		}
	}
	if local {
		return fmt.Errorf("前置代理不能指向本系统的监听端口 %d，以免循环代理", server.ServerPort)
	}
	return nil
}
