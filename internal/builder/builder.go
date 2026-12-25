package builder

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"Proxy2API/internal/config"
	poolout "Proxy2API/internal/outbound/pool"
	"Proxy2API/internal/ssuri"

	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/sip003"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/json/badoption"
)

// Build converts high level config into sing-box Options tree.
func Build(cfg *config.Config) (option.Options, error) {
	if err := ValidateUpstreams(cfg); err != nil {
		return option.Options{}, err
	}
	upstreams, err := buildUpstreamOutbounds(cfg)
	if err != nil {
		return option.Options{}, err
	}
	enablePool := cfg.ProbeOnly || cfg.Mode == "pool" || cfg.Mode == "hybrid"
	enableMultiPort := !cfg.ProbeOnly && (cfg.Mode == "multi-port" || cfg.Mode == "hybrid")
	enableSticky := enablePool && cfg.Sticky.Enabled && !cfg.ProbeOnly
	const stickyOutboundTag = poolout.Tag + "-sticky"

	baseOutbounds := make([]option.Outbound, 0, len(cfg.Nodes))
	memberTags := make([]string, 0, len(cfg.Nodes))
	metadata := make(map[string]poolout.MemberMeta)
	var failedNodes []string
	usedTags := make(map[string]int)
	usedStateKeys := make(map[string]int)
	if enablePool {
		usedTags[poolout.Tag] = 1
	}
	if enableSticky {
		usedTags[stickyOutboundTag] = 1
	}
	for _, ob := range upstreams {
		usedTags[ob.Tag] = 1
	}

	// Manual quarantine ("小黑屋") is a project-level, manual-only state kept in
	// the project config. Resolving it here means every reload re-applies the
	// same set to the freshly built pool, and it stays fully independent from
	// the failure-driven blacklist.
	quarantined := make(map[string]struct{}, len(cfg.QuarantinedNodes))
	for _, id := range cfg.QuarantinedNodes {
		if id = strings.TrimSpace(id); id != "" {
			quarantined[id] = struct{}{}
		}
	}

	totalNodes := len(cfg.Nodes)
	for i, node := range cfg.Nodes {
		if i > 0 && i%1000 == 0 {
			log.Printf("⏳ 正在构建节点... %d/%d", i, totalNodes)
		}
		baseTag := sanitizeTag(node.Name)
		if baseTag == "" {
			baseTag = fmt.Sprintf("node-%d", len(memberTags)+1)
		}

		tag := allocateOutboundTag(usedTags, baseTag)
		stateOccurrence := usedStateKeys[node.NodeKey()]
		usedStateKeys[node.NodeKey()] = stateOccurrence + 1

		outbound, err := buildNodeOutbound(tag, node.URI, cfg.SkipCertVerify)
		if err != nil {
			log.Printf("❌ 构建节点 %q 失败: %v（已跳过）", node.Name, err)
			failedNodes = append(failedNodes, node.Name)
			continue
		}
		upstream, _ := cfg.EffectiveUpstream(node)
		if upstream.Fingerprint() != "" {
			wrapper := outbound.Options.(option.DialerOptionsWrapper)
			dial := wrapper.TakeDialerOptions()
			dial.Detour = upstreamTag(upstream)
			wrapper.ReplaceDialerOptions(dial)
		}
		memberTags = append(memberTags, tag)
		baseOutbounds = append(baseOutbounds, outbound)
		priority := cfg.EffectiveNodePriority(node)
		meta := poolout.MemberMeta{
			ID:              node.StateIDForOccurrence(stateOccurrence),
			Order:           i,
			Name:            node.Name,
			URI:             node.URI,
			Source:          string(node.Source),
			Username:        node.Username,
			Password:        node.Password,
			Mode:            cfg.Mode,
			SubscriptionURL: node.SubscriptionURL,
			Priority:        priority,
			Suppressed:      node.Disabled,
		}
		meta.RouteFingerprint = upstream.Fingerprint()
		if meta.RouteFingerprint != "" {
			meta.UpstreamName = upstream.Name
			if meta.UpstreamName == "" {
				meta.UpstreamName = "前置代理"
			}
			// SOCKS and Shadowsocks use a separate datagram path for UDP.
			// Stream-based exits such as VLESS can carry UDP inside the tunnel.
			meta.TCPOnly = upstreamTCPOnly(upstream) && (outbound.Type == C.TypeSOCKS || outbound.Type == C.TypeShadowsocks)
		}
		meta.MaxConnections = cfg.Pool.MaxConnectionsPerNode
		if capacity, ok := cfg.Pool.NodeCapacityOverrides[meta.ID]; ok {
			meta.MaxConnections = capacity
		}
		// For multi-port and hybrid modes, use per-node port
		if cfg.ProbeOnly {
			// Catalog probes dial outbounds directly and expose no proxy endpoint.
			meta.Username, meta.Password = "", ""
		} else if cfg.Mode == "multi-port" || cfg.Mode == "hybrid" {
			meta.ListenAddress = cfg.MultiPort.Address
			meta.Port = node.Port
		} else {
			meta.ListenAddress = cfg.Listener.Address
			meta.Port = cfg.Listener.Port
		}

		if _, held := quarantined[meta.ID]; held {
			meta.Quarantined = true
		}

		metadata[tag] = meta
	}

	// Check if we have at least one valid node
	if len(baseOutbounds) == 0 {
		return option.Options{}, fmt.Errorf("没有可用节点（全部 %d 个节点均构建失败）", len(cfg.Nodes))
	}

	// Log summary
	if len(failedNodes) > 0 {
		log.Printf("⚠️  %d/%d 个节点构建失败并已跳过: %v", len(failedNodes), len(cfg.Nodes), failedNodes)
	}
	log.Printf("✅ 已成功构建 %d/%d 个节点", len(baseOutbounds), len(cfg.Nodes))

	// Print proxy links for each node
	if !cfg.ProbeOnly {
		printProxyLinks(cfg, metadata)
	}

	var (
		inbounds  []option.Inbound
		outbounds = make([]option.Outbound, len(baseOutbounds))
		route     option.RouteOptions
	)
	copy(outbounds, baseOutbounds)
	outbounds = append(outbounds, upstreams...)

	if !enablePool && !enableMultiPort {
		return option.Options{}, fmt.Errorf("不支持的运行模式 %s", cfg.Mode)
	}

	// Probe-only catalogs still need the pool to register their monitor nodes.
	if enablePool {
		var entryPort uint16
		if !cfg.ProbeOnly {
			inbound, err := buildPoolInbound(cfg)
			if err != nil {
				return option.Options{}, err
			}
			inbounds = append(inbounds, inbound)
			entryPort = cfg.Listener.Port
		}
		poolOptions := poolout.Options{
			Mode:                 cfg.Pool.Mode,
			Members:              memberTags,
			FailureThreshold:     cfg.Pool.FailureThreshold,
			BlacklistDuration:    cfg.Pool.BlacklistDuration,
			RetryEnabled:         cfg.Pool.RetryEnabledOrDefault(),
			RetryAttempts:        cfg.Pool.RetryAttempts,
			SuccessWindowSize:    cfg.Pool.SuccessWindow,
			SuccessPriorStrength: cfg.Pool.SuccessPriorStrength,
			SuccessExploreEvery:  cfg.Pool.SuccessExploreEvery,
			SuccessHotspotBand:   cfg.Pool.SuccessHotspotBand,
			SuccessHalfLife:      cfg.Pool.SuccessHalfLife,
			Metadata:             metadata,
			EntryPort:            entryPort,
		}
		outbounds = append(outbounds, option.Outbound{
			Type:    poolout.Type,
			Tag:     poolout.Tag,
			Options: &poolOptions,
		})
		route.Final = poolout.Tag

		// Build dedicated sticky entry: same node pool, but clients are pinned
		// to a single node by source IP. Coexists with the non-sticky entry.
		if enableSticky {
			const stickyInboundTag = "sticky-in"
			stickyInbound, err := buildStickyInbound(cfg)
			if err != nil {
				return option.Options{}, err
			}
			inbounds = append(inbounds, stickyInbound)
			stickyOptions := poolout.Options{
				Mode:                 "latency",
				Members:              memberTags,
				FailureThreshold:     cfg.Pool.FailureThreshold,
				BlacklistDuration:    cfg.Pool.BlacklistDuration,
				RetryEnabled:         cfg.Pool.RetryEnabledOrDefault(),
				RetryAttempts:        cfg.Pool.RetryAttempts,
				Metadata:             metadata,
				Sticky:               true,
				HonorStickySelection: true,
				EntryPort:            cfg.Sticky.Port,
			}
			outbounds = append(outbounds, option.Outbound{
				Type:    poolout.Type,
				Tag:     stickyOutboundTag,
				Options: &stickyOptions,
			})
			route.Rules = append(route.Rules, option.Rule{
				Type: C.RuleTypeDefault,
				DefaultOptions: option.DefaultRule{
					RawDefaultRule: option.RawDefaultRule{
						Inbound: badoption.Listable[string]{stickyInboundTag},
					},
					RuleAction: option.RuleAction{
						Action: C.RuleActionTypeRoute,
						RouteOptions: option.RouteActionOptions{
							Outbound: stickyOutboundTag,
						},
					},
				},
			})
		}
	}

	// Build multi-port inbounds (one port per node)
	if enableMultiPort {
		addr, err := parseAddr(cfg.MultiPort.Address)
		if err != nil {
			return option.Options{}, fmt.Errorf("解析多端口监听地址失败: %w", err)
		}
		for _, tag := range memberTags {
			meta := metadata[tag]
			perMeta := map[string]poolout.MemberMeta{tag: meta}
			poolTag := allocateOutboundTag(usedTags, poolout.Tag+"-"+tag)
			perOptions := poolout.Options{
				Mode:              "sequential",
				Members:           []string{tag},
				FailureThreshold:  cfg.Pool.FailureThreshold,
				BlacklistDuration: cfg.Pool.BlacklistDuration,
				RetryEnabled:      cfg.Pool.RetryEnabledOrDefault(),
				RetryAttempts:     cfg.Pool.RetryAttempts,
				Metadata:          perMeta,
			}
			perPool := option.Outbound{
				Type:    poolout.Type,
				Tag:     poolTag,
				Options: &perOptions,
			}
			outbounds = append(outbounds, perPool)
			inboundOptions := &option.HTTPMixedInboundOptions{
				ListenOptions: option.ListenOptions{
					Listen:     addr,
					ListenPort: meta.Port,
				},
			}
			username := cfg.MultiPort.Username
			password := cfg.MultiPort.Password
			if username != "" {
				inboundOptions.Users = []auth.User{{Username: username, Password: password}}
			}
			inboundTag := fmt.Sprintf("in-%s", tag)
			inbounds = append(inbounds, option.Inbound{
				Type:    C.TypeMixed,
				Tag:     inboundTag,
				Options: inboundOptions,
			})
			route.Rules = append(route.Rules, option.Rule{
				Type: C.RuleTypeDefault,
				DefaultOptions: option.DefaultRule{
					RawDefaultRule: option.RawDefaultRule{
						Inbound: badoption.Listable[string]{inboundTag},
					},
					RuleAction: option.RuleAction{
						Action: C.RuleActionTypeRoute,
						RouteOptions: option.RouteActionOptions{
							Outbound: poolTag,
						},
					},
				},
			})
		}
	}

	// Keep the existing system DNS behavior while making the resolver explicit
	// for sing-box 1.14's domain dialers and new DNS server format.
	route.DefaultDomainResolver = &option.DomainResolveOptions{Server: "local"}
	opts := option.Options{
		Log: &option.LogOptions{Level: strings.ToLower(cfg.LogLevel)},
		DNS: &option.DNSOptions{
			RawDNSOptions: option.RawDNSOptions{
				Servers: []option.DNSServerOptions{{
					Type: C.DNSTypeLocal, Tag: "local", Options: &option.LocalDNSServerOptions{},
				}},
				Final: "local",
			},
		},
		Inbounds:  inbounds,
		Outbounds: outbounds,
		Route:     &route,
	}
	if !cfg.ProbeOnly {
		opts.Experimental = &option.ExperimentalOptions{
			ClashAPI: &option.ClashAPIOptions{
				ExternalController: fmt.Sprintf("0.0.0.0:%d", clashAPIPort(cfg)),
			},
		}
	}
	return opts, nil
}

func clashAPIPort(cfg *config.Config) uint16 {
	if cfg != nil && cfg.ClashAPIPort > 0 {
		return cfg.ClashAPIPort
	}
	return 9092
}

func buildPoolInbound(cfg *config.Config) (option.Inbound, error) {
	listenAddr, err := parseAddr(cfg.Listener.Address)
	if err != nil {
		return option.Inbound{}, fmt.Errorf("解析监听地址失败: %w", err)
	}
	inboundOptions := &option.HTTPMixedInboundOptions{
		ListenOptions: option.ListenOptions{
			Listen:     listenAddr,
			ListenPort: cfg.Listener.Port,
		},
	}
	if cfg.Listener.Username != "" {
		inboundOptions.Users = []auth.User{{
			Username: cfg.Listener.Username,
			Password: cfg.Listener.Password,
		}}
	}
	inbound := option.Inbound{
		Type:    C.TypeMixed,
		Tag:     "http-in",
		Options: inboundOptions,
	}
	return inbound, nil
}

// buildStickyInbound builds the dedicated sticky-session entry inbound.
// It mirrors the pool inbound but listens on the configured sticky port and
// reuses the listener's address and credentials.
func buildStickyInbound(cfg *config.Config) (option.Inbound, error) {
	listenAddr, err := parseAddr(cfg.Listener.Address)
	if err != nil {
		return option.Inbound{}, fmt.Errorf("解析监听地址失败: %w", err)
	}
	inboundOptions := &option.HTTPMixedInboundOptions{
		ListenOptions: option.ListenOptions{
			Listen:     listenAddr,
			ListenPort: cfg.Sticky.Port,
		},
	}
	if cfg.Listener.Username != "" {
		inboundOptions.Users = []auth.User{{
			Username: cfg.Listener.Username,
			Password: cfg.Listener.Password,
		}}
	}
	return option.Inbound{
		Type:    C.TypeMixed,
		Tag:     "sticky-in",
		Options: inboundOptions,
	}, nil
}

func buildNodeOutbound(tag, rawURI string, skipCertVerify bool) (option.Outbound, error) {
	if isShadowsocksURI(rawURI) {
		opts, err := buildShadowsocksOptions(rawURI)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeShadowsocks, Tag: tag, Options: &opts}, nil
	}

	parsed, err := url.Parse(rawURI)
	if err != nil {
		normalizedURI, normalized := normalizeHysteria2PortHoppingURI(rawURI)
		if !normalized {
			return option.Outbound{}, fmt.Errorf("解析 URI 失败: %w", err)
		}
		parsed, err = url.Parse(normalizedURI)
		if err != nil {
			return option.Outbound{}, fmt.Errorf("解析 URI 失败: %w", err)
		}
	}
	switch strings.ToLower(parsed.Scheme) {
	case "vless":
		opts, err := buildVLESSOptions(parsed, skipCertVerify)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeVLESS, Tag: tag, Options: &opts}, nil
	case "hysteria2", "hy2":
		opts, err := buildHysteria2Options(parsed, skipCertVerify)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeHysteria2, Tag: tag, Options: &opts}, nil
	case "trojan":
		opts, err := buildTrojanOptions(parsed, skipCertVerify)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeTrojan, Tag: tag, Options: &opts}, nil
	case "anytls":
		opts, err := buildAnyTLSOptions(parsed, skipCertVerify)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeAnyTLS, Tag: tag, Options: &opts}, nil
	case "tuic":
		opts, err := buildTUICOptions(parsed, skipCertVerify)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeTUIC, Tag: tag, Options: &opts}, nil
	case "vmess":
		opts, err := buildVMessOptions(rawURI, skipCertVerify)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeVMess, Tag: tag, Options: &opts}, nil
	case "socks5", "socks5h", "socks":
		opts, err := buildSOCKSOptions(parsed)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeSOCKS, Tag: tag, Options: &opts}, nil
	case "http", "https":
		opts, err := buildHTTPProxyOptions(parsed, skipCertVerify)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeHTTP, Tag: tag, Options: &opts}, nil
	case "ssr", "shadowsocksr":
		opts, err := buildShadowsocksROptions(rawURI)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeShadowsocksR, Tag: tag, Options: &opts}, nil
	case "hysteria":
		opts, err := buildHysteriaOptions(parsed, skipCertVerify)
		if err != nil {
			return option.Outbound{}, err
		}
		return option.Outbound{Type: C.TypeHysteria, Tag: tag, Options: &opts}, nil
	default:
		return option.Outbound{}, fmt.Errorf("不支持的协议 %q", parsed.Scheme)
	}
}

func buildVLESSOptions(u *url.URL, skipCertVerify bool) (option.VLESSOutboundOptions, error) {
	uuid := u.User.Username()
	if uuid == "" {
		return option.VLESSOutboundOptions{}, errors.New("VLESS URI 的用户信息中缺少 UUID")
	}
	server, port, err := hostPort(u, 443)
	if err != nil {
		return option.VLESSOutboundOptions{}, err
	}
	query := u.Query()

	// Pre-validate flow - reject unsupported XTLS flows
	if flow := query.Get("flow"); flow != "" {
		unsupportedFlows := []string{"xtls-rprx-direct", "xtls-rprx-origin", "xtls-rprx-splice"}
		flowLower := strings.ToLower(flow)
		for _, unsupported := range unsupportedFlows {
			if flowLower == unsupported {
				return option.VLESSOutboundOptions{}, fmt.Errorf("不支持的 flow：%s（旧版 XTLS 已弃用）", flow)
			}
		}
	}

	opts := option.VLESSOutboundOptions{
		UUID:          uuid,
		ServerOptions: option.ServerOptions{Server: server, ServerPort: uint16(port)},
		Network:       option.NetworkList(""),
	}
	if flow := query.Get("flow"); flow != "" {
		opts.Flow = flow
	}
	if packetEncoding := query.Get("packetEncoding"); packetEncoding != "" {
		// sing-box only accepts "packetaddr" or "xudp"; any other value makes
		// sing-box panic while formatting the error (it stringifies a *string).
		// Reject unknown values here so the node is skipped instead of crashing.
		switch packetEncoding {
		case "packetaddr", "xudp":
			opts.PacketEncoding = &packetEncoding
		default:
			return option.VLESSOutboundOptions{}, fmt.Errorf("不支持的 packetEncoding：%s", packetEncoding)
		}
	}
	if transport, err := buildV2RayTransport(query); err != nil {
		return option.VLESSOutboundOptions{}, err
	} else if transport != nil {
		opts.Transport = transport
	}
	if tlsOptions, err := buildTLSOptions(query, skipCertVerify); err != nil {
		return option.VLESSOutboundOptions{}, err
	} else if tlsOptions != nil {
		opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{TLS: tlsOptions}
	}
	return opts, nil
}

func buildHysteria2Options(u *url.URL, skipCertVerify bool) (option.Hysteria2OutboundOptions, error) {
	password := u.User.String()
	server, port, hopPorts, err := hysteria2HostPort(u, 443)
	if err != nil {
		return option.Hysteria2OutboundOptions{}, err
	}
	query := u.Query()
	hopPorts = appendUniqueStrings(hopPorts, parseHysteria2Ports(query.Get("ports"))...)
	hopPorts = appendUniqueStrings(hopPorts, parseHysteria2Ports(query.Get("server_ports"))...)
	hopPorts = appendUniqueStrings(hopPorts, parseHysteria2Ports(query.Get("mport"))...)
	opts := option.Hysteria2OutboundOptions{
		ServerOptions: option.ServerOptions{Server: server, ServerPort: uint16(port)},
		Password:      password,
	}
	if len(hopPorts) > 0 {
		opts.ServerPorts = badoption.Listable[string](hopPorts)
	}
	if hopInterval := query.Get("hop_interval"); hopInterval != "" {
		d, err := time.ParseDuration(hopInterval)
		if err != nil {
			return option.Hysteria2OutboundOptions{}, fmt.Errorf("无效的 hop_interval %q: %w", hopInterval, err)
		}
		opts.HopInterval = badoption.Duration(d)
	} else if hopInterval := query.Get("hopInterval"); hopInterval != "" {
		d, err := time.ParseDuration(hopInterval)
		if err != nil {
			return option.Hysteria2OutboundOptions{}, fmt.Errorf("无效的 hopInterval %q: %w", hopInterval, err)
		}
		opts.HopInterval = badoption.Duration(d)
	}
	if up := query.Get("upMbps"); up != "" {
		opts.UpMbps = atoiDefault(up)
	}
	if down := query.Get("downMbps"); down != "" {
		opts.DownMbps = atoiDefault(down)
	}
	if obfs := query.Get("obfs"); obfs != "" {
		opts.Obfs = &option.Hysteria2Obfs{Type: obfs, Password: query.Get("obfs-password")}
	}
	opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{TLS: hysteriaTLSOptions(server, query, skipCertVerify)}
	return opts, nil
}

func hysteriaTLSOptions(host string, query url.Values, skipCertVerify bool) *option.OutboundTLSOptions {
	tlsOptions := &option.OutboundTLSOptions{
		Enabled:    true,
		ServerName: host,
		Insecure:   skipCertVerify,
	}
	if sni := query.Get("sni"); sni != "" {
		tlsOptions.ServerName = sni
	}
	insecure := query.Get("insecure")
	if insecure == "" {
		insecure = query.Get("allowInsecure")
	}
	if insecure != "" {
		tlsOptions.Insecure = insecure == "1" || strings.EqualFold(insecure, "true")
	}
	if alpn := query.Get("alpn"); alpn != "" {
		tlsOptions.ALPN = badoption.Listable[string](strings.Split(alpn, ","))
	}
	return tlsOptions
}

func buildTLSOptions(query url.Values, skipCertVerify bool) (*option.OutboundTLSOptions, error) {
	security := strings.ToLower(query.Get("security"))
	if security == "" || security == "none" {
		return nil, nil
	}
	tlsOptions := &option.OutboundTLSOptions{Enabled: true, Insecure: skipCertVerify}
	if sni := query.Get("sni"); sni != "" {
		tlsOptions.ServerName = sni
	}
	insecure := query.Get("allowInsecure")
	if insecure == "" {
		insecure = query.Get("insecure")
	}
	if insecure != "" {
		tlsOptions.Insecure = insecure == "1" || strings.EqualFold(insecure, "true")
	}
	if alpn := query.Get("alpn"); alpn != "" {
		tlsOptions.ALPN = badoption.Listable[string](strings.Split(alpn, ","))
	}
	fp := query.Get("fp")
	if fp != "" {
		tlsOptions.UTLS = &option.OutboundUTLSOptions{Enabled: true, Fingerprint: fp}
	}
	if security == "reality" {
		pbk := query.Get("pbk")
		// Validate reality public key - must be valid base64 and 32 bytes (43-44 chars base64)
		if pbk == "" {
			return nil, fmt.Errorf("Reality 安全配置需要 public_key（pbk 参数）")
		}
		// Try to decode the public key to validate it
		decoded, err := base64.RawURLEncoding.DecodeString(pbk)
		if err != nil {
			decoded, err = base64.StdEncoding.DecodeString(pbk)
			if err != nil {
				return nil, fmt.Errorf("无效的 Reality public_key: %w", err)
			}
		}
		if len(decoded) != 32 {
			return nil, fmt.Errorf("无效的 Reality public_key：应为 32 字节，实际为 %d 字节", len(decoded))
		}
		tlsOptions.Reality = &option.OutboundRealityOptions{Enabled: true, PublicKey: pbk, ShortID: query.Get("sid")}
		// Reality requires uTLS; use default fingerprint if not specified
		if tlsOptions.UTLS == nil {
			if fp == "" {
				fp = "chrome"
			}
			tlsOptions.UTLS = &option.OutboundUTLSOptions{Enabled: true, Fingerprint: fp}
		}
	}
	return tlsOptions, nil
}

func buildV2RayTransport(query url.Values) (*option.V2RayTransportOptions, error) {
	transportType := strings.ToLower(query.Get("type"))
	if transportType == "" || transportType == "tcp" {
		return nil, nil
	}

	// Pre-validate transport type - reject unsupported types early
	unsupportedTransports := map[string]bool{
		"kcp":  true,
		"raw":  true,
		"quic": true, // sing-box doesn't support QUIC as V2Ray transport
	}
	if unsupportedTransports[transportType] {
		return nil, fmt.Errorf("不支持的传输类型：%s", transportType)
	}

	options := &option.V2RayTransportOptions{Type: transportType}
	switch transportType {
	case C.V2RayTransportTypeWebsocket:
		wsPath := query.Get("path")
		// 解析 path 中的 early data 参数，如 /path?ed=2048
		if idx := strings.Index(wsPath, "?ed="); idx != -1 {
			edPart := wsPath[idx+4:]
			wsPath = wsPath[:idx]
			// 解析 ed 值
			edValue := edPart
			if ampIdx := strings.Index(edPart, "&"); ampIdx != -1 {
				edValue = edPart[:ampIdx]
			}
			if ed, err := strconv.Atoi(edValue); err == nil && ed > 0 {
				options.WebsocketOptions.MaxEarlyData = uint32(ed)
				options.WebsocketOptions.EarlyDataHeaderName = "Sec-WebSocket-Protocol"
			}
		}
		options.WebsocketOptions.Path = wsPath
		if host := query.Get("host"); host != "" {
			options.WebsocketOptions.Headers = badoption.HTTPHeader{"Host": {host}}
		}
	case C.V2RayTransportTypeHTTP:
		options.HTTPOptions.Path = query.Get("path")
		if host := query.Get("host"); host != "" {
			options.HTTPOptions.Host = badoption.Listable[string]{host}
		}
	case C.V2RayTransportTypeGRPC:
		options.GRPCOptions.ServiceName = query.Get("serviceName")
	case C.V2RayTransportTypeHTTPUpgrade:
		options.HTTPUpgradeOptions.Path = query.Get("path")
	case "xhttp":
		// XHTTP is not supported by sing-box, fallback to HTTPUpgrade
		log.Printf("⚠️  sing-box 不支持 XHTTP 传输，已回退到 HTTPUpgrade")
		options.Type = C.V2RayTransportTypeHTTPUpgrade
		options.HTTPUpgradeOptions.Path = query.Get("path")
		if host := query.Get("host"); host != "" {
			options.HTTPUpgradeOptions.Headers = badoption.HTTPHeader{"Host": {host}}
		}
	default:
		return nil, fmt.Errorf("不支持的传输类型 %q", transportType)
	}
	return options, nil
}

func buildShadowsocksOptions(rawURI string) (option.ShadowsocksOutboundOptions, error) {
	parsed, err := ssuri.Parse(rawURI)
	if err != nil {
		return option.ShadowsocksOutboundOptions{}, err
	}

	method := normalizeShadowsocksMethod(parsed.Method)
	password := parsed.Password

	opts := option.ShadowsocksOutboundOptions{
		ServerOptions: option.ServerOptions{Server: parsed.Server, ServerPort: uint16(parsed.Port)},
		Method:        method,
		Password:      password,
	}

	if plugin := parsed.Query.Get("plugin"); plugin != "" {
		name, options, _ := strings.Cut(plugin, ";")
		switch name {
		case "obfs-local", "simple-obfs", "obfs":
			opts.Plugin = "obfs-local"
			args, err := sip003.ParsePluginOptions(options)
			if err != nil {
				return opts, errors.New("Shadowsocks obfs 参数格式无效")
			}
			if mode, ok := args.Get("obfs"); ok && mode != "tls" && mode != "http" {
				return opts, fmt.Errorf("不支持 Shadowsocks obfs 模式 %q", mode)
			}
			opts.PluginOptions = options
		default:
			return opts, fmt.Errorf("不支持 Shadowsocks 插件 %q", name)
		}
	}

	return opts, nil
}

func isShadowsocksURI(rawURI string) bool {
	lower := strings.ToLower(rawURI)
	return strings.HasPrefix(lower, "ss://") || strings.HasPrefix(lower, "shadowsocks://")
}

func buildTrojanOptions(u *url.URL, skipCertVerify bool) (option.TrojanOutboundOptions, error) {
	password := u.User.Username()
	if password == "" {
		return option.TrojanOutboundOptions{}, errors.New("Trojan URI 的用户信息中缺少密码")
	}

	server, port, err := hostPort(u, 443)
	if err != nil {
		return option.TrojanOutboundOptions{}, err
	}

	query := u.Query()
	opts := option.TrojanOutboundOptions{
		ServerOptions: option.ServerOptions{Server: server, ServerPort: uint16(port)},
		Password:      password,
		Network:       option.NetworkList(""),
	}

	// Parse TLS options
	if tlsOptions, err := buildTrojanTLSOptions(query, skipCertVerify); err != nil {
		return option.TrojanOutboundOptions{}, err
	} else if tlsOptions != nil {
		opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{TLS: tlsOptions}
	}

	// Parse transport options
	if transport, err := buildV2RayTransport(query); err != nil {
		return option.TrojanOutboundOptions{}, err
	} else if transport != nil {
		opts.Transport = transport
	}

	return opts, nil
}

func buildAnyTLSOptions(u *url.URL, skipCertVerify bool) (option.AnyTLSOutboundOptions, error) {
	password := u.User.Username()
	if password == "" {
		password, _ = u.User.Password()
	}

	server, port, err := hostPort(u, 443)
	if err != nil {
		return option.AnyTLSOutboundOptions{}, err
	}

	query := u.Query()
	opts := option.AnyTLSOutboundOptions{
		ServerOptions: option.ServerOptions{Server: server, ServerPort: uint16(port)},
		Password:      password,
	}

	// Parse TLS options
	if tlsOptions, err := buildTLSOptions(query, skipCertVerify); err != nil {
		return option.AnyTLSOutboundOptions{}, err
	} else if tlsOptions != nil {
		opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{TLS: tlsOptions}
	} else {
		// AnyTLS defaults to TLS enabled
		opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{
			TLS: &option.OutboundTLSOptions{
				Enabled:    true,
				ServerName: server,
				Insecure:   skipCertVerify,
			},
		}
	}

	return opts, nil
}

func buildTUICOptions(u *url.URL, skipCertVerify bool) (option.TUICOutboundOptions, error) {
	uuid := u.User.Username()
	password, _ := u.User.Password()

	server, port, err := hostPort(u, 443)
	if err != nil {
		return option.TUICOutboundOptions{}, err
	}

	query := u.Query()
	opts := option.TUICOutboundOptions{
		ServerOptions: option.ServerOptions{Server: server, ServerPort: uint16(port)},
		UUID:          uuid,
		Password:      password,
	}

	// Congestion control (bbr, cubic, new_reno)
	if cc := query.Get("congestion_control"); cc != "" {
		opts.CongestionControl = cc
	}

	// UDP relay mode (native, quic)
	if udpMode := query.Get("udp_relay_mode"); udpMode != "" {
		opts.UDPRelayMode = udpMode
	}

	// TLS options (TUIC always uses TLS)
	tlsOptions := &option.OutboundTLSOptions{
		Enabled:    true,
		ServerName: server,
		Insecure:   skipCertVerify,
	}
	if sni := query.Get("sni"); sni != "" {
		tlsOptions.ServerName = sni
	}
	insecure := query.Get("allowInsecure")
	if insecure == "" {
		insecure = query.Get("insecure")
	}
	if insecure != "" {
		tlsOptions.Insecure = insecure == "1" || strings.EqualFold(insecure, "true")
	}
	if alpn := query.Get("alpn"); alpn != "" {
		tlsOptions.ALPN = badoption.Listable[string](strings.Split(alpn, ","))
	}
	opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{TLS: tlsOptions}

	return opts, nil
}

// vmessJSON represents the JSON structure of a VMess URI
type vmessJSON struct {
	V    interface{} `json:"v"`    // Version, can be string or int
	PS   string      `json:"ps"`   // Remarks/name
	Add  string      `json:"add"`  // Server address
	Port interface{} `json:"port"` // Server port, can be string or int
	ID   string      `json:"id"`   // UUID
	Aid  interface{} `json:"aid"`  // Alter ID, can be string or int
	Scy  string      `json:"scy"`  // Security/cipher
	Net  string      `json:"net"`  // Network type (tcp, ws, etc.)
	Type string      `json:"type"` // Header type
	Host string      `json:"host"` // Host header
	Path string      `json:"path"` // Path
	TLS  string      `json:"tls"`  // TLS (tls or empty)
	SNI  string      `json:"sni"`  // SNI
	ALPN string      `json:"alpn"` // ALPN
	FP   string      `json:"fp"`   // Fingerprint
}

func (v *vmessJSON) GetPort() int {
	switch p := v.Port.(type) {
	case float64:
		return int(p)
	case int:
		return p
	case string:
		port, _ := strconv.Atoi(p)
		return port
	}
	return 443
}

func (v *vmessJSON) GetAlterId() int {
	switch a := v.Aid.(type) {
	case float64:
		return int(a)
	case int:
		return a
	case string:
		aid, _ := strconv.Atoi(a)
		return aid
	}
	return 0
}

func buildVMessOptions(rawURI string, skipCertVerify bool) (option.VMessOutboundOptions, error) {
	// Remove vmess:// prefix
	encoded := strings.TrimPrefix(rawURI, "vmess://")

	// Try to decode as base64 JSON (standard format)
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		// Try URL-safe base64
		decoded, err = base64.RawURLEncoding.DecodeString(encoded)
		if err != nil {
			// Try as URL format: vmess://uuid@server:port?...
			return buildVMessOptionsFromURL(rawURI, skipCertVerify)
		}
	}

	var vmess vmessJSON
	if err := json.Unmarshal(decoded, &vmess); err != nil {
		return option.VMessOutboundOptions{}, fmt.Errorf("解析 VMess JSON 失败: %w", err)
	}

	if vmess.Add == "" {
		return option.VMessOutboundOptions{}, errors.New("VMess 缺少服务器地址")
	}
	if vmess.ID == "" {
		return option.VMessOutboundOptions{}, errors.New("VMess 缺少 UUID")
	}

	port := vmess.GetPort()
	if port == 0 {
		port = 443
	}

	opts := option.VMessOutboundOptions{
		ServerOptions: option.ServerOptions{
			Server:     vmess.Add,
			ServerPort: uint16(port),
		},
		UUID:     vmess.ID,
		AlterId:  vmess.GetAlterId(),
		Security: vmess.Scy,
	}

	// Default security
	if opts.Security == "" {
		opts.Security = "auto"
	}

	// Build transport options
	if vmess.Net != "" && vmess.Net != "tcp" {
		transport := &option.V2RayTransportOptions{}
		switch vmess.Net {
		case "ws":
			transport.Type = C.V2RayTransportTypeWebsocket
			wsPath := vmess.Path
			// Handle early data in path
			if idx := strings.Index(wsPath, "?ed="); idx != -1 {
				edPart := wsPath[idx+4:]
				wsPath = wsPath[:idx]
				edValue := edPart
				if ampIdx := strings.Index(edPart, "&"); ampIdx != -1 {
					edValue = edPart[:ampIdx]
				}
				if ed, err := strconv.Atoi(edValue); err == nil && ed > 0 {
					transport.WebsocketOptions.MaxEarlyData = uint32(ed)
					transport.WebsocketOptions.EarlyDataHeaderName = "Sec-WebSocket-Protocol"
				}
			}
			transport.WebsocketOptions.Path = wsPath
			if vmess.Host != "" {
				transport.WebsocketOptions.Headers = badoption.HTTPHeader{"Host": {vmess.Host}}
			}
		case "h2":
			transport.Type = C.V2RayTransportTypeHTTP
			transport.HTTPOptions.Path = vmess.Path
			if vmess.Host != "" {
				transport.HTTPOptions.Host = badoption.Listable[string]{vmess.Host}
			}
		case "grpc":
			transport.Type = C.V2RayTransportTypeGRPC
			transport.GRPCOptions.ServiceName = vmess.Path
		default:
			transport.Type = vmess.Net
		}
		opts.Transport = transport
	}

	// Build TLS options
	if vmess.TLS == "tls" {
		tlsOptions := &option.OutboundTLSOptions{Enabled: true, Insecure: skipCertVerify}
		if vmess.SNI != "" {
			tlsOptions.ServerName = vmess.SNI
		} else if vmess.Host != "" {
			tlsOptions.ServerName = vmess.Host
		}
		if vmess.ALPN != "" {
			tlsOptions.ALPN = badoption.Listable[string](strings.Split(vmess.ALPN, ","))
		}
		if vmess.FP != "" {
			tlsOptions.UTLS = &option.OutboundUTLSOptions{Enabled: true, Fingerprint: vmess.FP}
		}
		opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{TLS: tlsOptions}
	}

	return opts, nil
}

func buildVMessOptionsFromURL(rawURI string, skipCertVerify bool) (option.VMessOutboundOptions, error) {
	parsed, err := url.Parse(rawURI)
	if err != nil {
		return option.VMessOutboundOptions{}, fmt.Errorf("解析 VMess URL 失败: %w", err)
	}

	uuid := parsed.User.Username()
	if uuid == "" {
		return option.VMessOutboundOptions{}, errors.New("VMess URI 缺少 UUID")
	}

	server, port, err := hostPort(parsed, 443)
	if err != nil {
		return option.VMessOutboundOptions{}, err
	}

	query := parsed.Query()
	opts := option.VMessOutboundOptions{
		ServerOptions: option.ServerOptions{
			Server:     server,
			ServerPort: uint16(port),
		},
		UUID:     uuid,
		Security: query.Get("encryption"),
	}

	if opts.Security == "" {
		opts.Security = "auto"
	}

	if aid := query.Get("alterId"); aid != "" {
		opts.AlterId, _ = strconv.Atoi(aid)
	}

	// Build transport
	if transport, err := buildV2RayTransport(query); err != nil {
		return option.VMessOutboundOptions{}, err
	} else if transport != nil {
		opts.Transport = transport
	}

	// Build TLS
	if tlsOptions, err := buildTLSOptions(query, skipCertVerify); err != nil {
		return option.VMessOutboundOptions{}, err
	} else if tlsOptions != nil {
		opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{TLS: tlsOptions}
	}

	return opts, nil
}

func buildTrojanTLSOptions(query url.Values, skipCertVerify bool) (*option.OutboundTLSOptions, error) {
	// Trojan always uses TLS by default
	tlsOptions := &option.OutboundTLSOptions{Enabled: true, Insecure: skipCertVerify}

	if sni := query.Get("sni"); sni != "" {
		tlsOptions.ServerName = sni
	}
	if peer := query.Get("peer"); peer != "" && tlsOptions.ServerName == "" {
		tlsOptions.ServerName = peer
	}

	insecure := query.Get("allowInsecure")
	if insecure == "" {
		insecure = query.Get("insecure")
	}
	if insecure != "" {
		tlsOptions.Insecure = insecure == "1" || strings.EqualFold(insecure, "true")
	}

	if alpn := query.Get("alpn"); alpn != "" {
		tlsOptions.ALPN = badoption.Listable[string](strings.Split(alpn, ","))
	}

	// A large number of modern Trojan providers reject the Go TLS fingerprint
	// with a bare EOF while accepting Clash/Mihomo clients. Match their common
	// Chrome ClientHello unless the URI explicitly selects another fingerprint.
	fp := strings.TrimSpace(query.Get("fp"))
	if fp == "" {
		fp = "chrome"
	}
	if !strings.EqualFold(fp, "none") {
		tlsOptions.UTLS = &option.OutboundUTLSOptions{Enabled: true, Fingerprint: fp}
	}

	return tlsOptions, nil
}

func hostPort(u *url.URL, defaultPort int) (string, int, error) {
	host := u.Hostname()
	if host == "" {
		return "", 0, errors.New("缺少主机地址")
	}
	portStr := u.Port()
	if portStr == "" {
		portStr = strconv.Itoa(defaultPort)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, fmt.Errorf("无效的端口 %q", portStr)
	}
	return host, port, nil
}

func normalizeHysteria2PortHoppingURI(rawURI string) (string, bool) {
	lowerURI := strings.ToLower(rawURI)
	if !strings.HasPrefix(lowerURI, "hysteria2://") && !strings.HasPrefix(lowerURI, "hy2://") {
		return "", false
	}

	schemeSep := strings.Index(rawURI, "://")
	if schemeSep == -1 {
		return "", false
	}

	scheme := rawURI[:schemeSep]
	rest := rawURI[schemeSep+3:]

	fragment := ""
	if idx := strings.Index(rest, "#"); idx != -1 {
		fragment = rest[idx:]
		rest = rest[:idx]
	}

	rawQuery := ""
	if idx := strings.Index(rest, "?"); idx != -1 {
		rawQuery = rest[idx+1:]
		rest = rest[:idx]
	}

	atIdx := strings.LastIndex(rest, "@")
	if atIdx == -1 {
		return "", false
	}
	userInfo := rest[:atIdx]
	authority := rest[atIdx+1:]

	portSep := strings.LastIndex(authority, ":")
	if portSep == -1 {
		return "", false
	}
	host := authority[:portSep]
	rawPort := strings.TrimSpace(authority[portSep+1:])
	if host == "" || rawPort == "" {
		return "", false
	}

	if _, err := strconv.Atoi(rawPort); err == nil {
		return "", false
	}
	if !looksLikeHysteria2PortSet(rawPort) {
		return "", false
	}

	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		values = url.Values{}
	}
	if strings.TrimSpace(values.Get("ports")) == "" && strings.TrimSpace(values.Get("server_ports")) == "" && strings.TrimSpace(values.Get("mport")) == "" {
		values.Set("ports", rawPort)
	}

	normalizedURI := fmt.Sprintf("%s://%s@%s:%d", scheme, userInfo, host, 443)
	if encoded := values.Encode(); encoded != "" {
		normalizedURI += "?" + encoded
	}
	normalizedURI += fragment

	return normalizedURI, true
}

func looksLikeHysteria2PortSet(v string) bool {
	if v == "" {
		return false
	}
	for _, r := range v {
		if (r >= '0' && r <= '9') || r == '-' || r == ',' {
			continue
		}
		return false
	}
	return true
}

func hysteria2HostPort(u *url.URL, defaultPort int) (string, int, []string, error) {
	host := u.Hostname()
	if host == "" {
		return "", 0, nil, errors.New("缺少主机地址")
	}

	port := defaultPort
	var hopPorts []string
	rawPort := strings.TrimSpace(u.Port())
	if rawPort == "" {
		return host, port, hopPorts, nil
	}

	if numericPort, err := strconv.Atoi(rawPort); err == nil {
		return host, numericPort, hopPorts, nil
	}

	hopPorts = append(hopPorts, rawPort)
	return host, port, hopPorts, nil
}

func parseHysteria2Ports(value string) []string {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	parts := strings.Split(value, ",")
	ports := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			ports = append(ports, normalizeHysteria2PortRange(part))
		}
	}
	return ports
}

func normalizeHysteria2PortRange(portRange string) string {
	if strings.Contains(portRange, ":") {
		return portRange
	}
	if strings.Count(portRange, "-") == 1 {
		return strings.Replace(portRange, "-", ":", 1)
	}
	return portRange
}

func appendUniqueStrings(base []string, values ...string) []string {
	if len(values) == 0 {
		return base
	}
	seen := make(map[string]struct{}, len(base))
	for _, item := range base {
		seen[item] = struct{}{}
	}
	for _, item := range values {
		if item == "" {
			continue
		}
		if _, ok := seen[item]; ok {
			continue
		}
		seen[item] = struct{}{}
		base = append(base, item)
	}
	return base
}

// normalizeShadowsocksMethod maps common Shadowsocks method aliases to the
// canonical names expected by sing-box.
func normalizeShadowsocksMethod(method string) string {
	aliases := map[string]string{
		"chacha20-poly1305": "chacha20-ietf-poly1305",
		"chacha20":          "chacha20-ietf",
		"auto":              "aes-128-gcm", // "auto" is not valid in sing-box, default to aes-128-gcm
	}
	if canonical, ok := aliases[strings.ToLower(method)]; ok {
		return canonical
	}
	return method
}

func buildSOCKSOptions(u *url.URL) (option.SOCKSOutboundOptions, error) {
	server, port, err := hostPort(u, 1080)
	if err != nil {
		return option.SOCKSOutboundOptions{}, err
	}
	opts := option.SOCKSOutboundOptions{
		ServerOptions: option.ServerOptions{Server: server, ServerPort: uint16(port)},
		Version:       "5",
		Network:       option.NetworkList(""),
	}
	if u.User != nil {
		opts.Username = u.User.Username()
		if pass, ok := u.User.Password(); ok {
			opts.Password = pass
		}
	}
	return opts, nil
}

func buildHTTPProxyOptions(u *url.URL, skipCertVerify bool) (option.HTTPOutboundOptions, error) {
	server, port, err := hostPort(u, 8080)
	if err != nil {
		return option.HTTPOutboundOptions{}, err
	}
	opts := option.HTTPOutboundOptions{
		ServerOptions: option.ServerOptions{Server: server, ServerPort: uint16(port)},
	}
	if u.User != nil {
		opts.Username = u.User.Username()
		if pass, ok := u.User.Password(); ok {
			opts.Password = pass
		}
	}
	if strings.ToLower(u.Scheme) == "https" {
		opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{
			TLS: &option.OutboundTLSOptions{
				Enabled:    true,
				ServerName: u.Hostname(),
				Insecure:   skipCertVerify,
			},
		}
	}
	return opts, nil
}

func parseAddr(value string) (*badoption.Addr, error) {
	addr := strings.TrimSpace(value)
	if addr == "" {
		return nil, nil
	}
	parsed, err := netip.ParseAddr(addr)
	if err != nil {
		return nil, err
	}
	bad := badoption.Addr(parsed)
	return &bad, nil
}

// Every issued tag is also a possible node name. Remember the last suffix
// tried for each base so a large group of same-name nodes can be built in order.
func allocateOutboundTag(used map[string]int, base string) string {
	if used[base] == 0 {
		used[base] = 1
		return base
	}
	for suffix := used[base] + 1; ; suffix++ {
		candidate := base + "-" + strconv.Itoa(suffix)
		if used[candidate] == 0 {
			used[base] = suffix
			used[candidate] = 1
			return candidate
		}
	}
}

func sanitizeTag(name string) string {
	lower := strings.ToLower(name)
	lower = strings.TrimSpace(lower)
	if lower == "" {
		return ""
	}
	segments := strings.FieldsFunc(lower, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
	})
	result := strings.Join(segments, "-")
	result = strings.Trim(result, "-")
	return result
}

func atoiDefault(value string) int {
	if strings.HasSuffix(value, "mbps") {
		value = strings.TrimSuffix(value, "mbps")
	}
	if strings.HasSuffix(value, "Mbps") {
		value = strings.TrimSuffix(value, "Mbps")
	}
	v, _ := strconv.Atoi(value)
	return v
}

// printProxyLinks prints all proxy connection information at startup
func printProxyLinks(cfg *config.Config, metadata map[string]poolout.MemberMeta) {
	log.Println("")
	log.Println("📡 Proxy Links:")
	log.Println("═══════════════════════════════════════════════════════════════")

	showPoolEntry := cfg.Mode == "pool" || cfg.Mode == "hybrid"
	showMultiPort := cfg.Mode == "multi-port" || cfg.Mode == "hybrid"

	if showPoolEntry {
		// Pool mode: single entry point for all nodes
		var auth string
		if cfg.Listener.Username != "" {
			auth = fmt.Sprintf("%s:%s@", cfg.Listener.Username, cfg.Listener.Password)
		}
		httpProxyURL := fmt.Sprintf("http://%s%s:%d", auth, cfg.Listener.Address, cfg.Listener.Port)
		socksProxyURL := fmt.Sprintf("socks5://%s%s:%d", auth, cfg.Listener.Address, cfg.Listener.Port)
		log.Printf("🌐 节点池入口：")
		log.Printf("   HTTP:   %s", httpProxyURL)
		log.Printf("   SOCKS5: %s", socksProxyURL)
		log.Println("")
		log.Printf("   节点池中的节点（%d 个）：", len(metadata))
		for _, meta := range metadata {
			log.Printf("   • %s", meta.Name)
		}
		if cfg.Sticky.Enabled {
			log.Println("")
			stickyHTTP := fmt.Sprintf("http://%s%s:%d", auth, cfg.Listener.Address, cfg.Sticky.Port)
			stickySOCKS := fmt.Sprintf("socks5://%s%s:%d", auth, cfg.Listener.Address, cfg.Sticky.Port)
			log.Printf("📌 粘性代理入口（按客户端 IP 固定）：")
			log.Printf("   HTTP:   %s", stickyHTTP)
			log.Printf("   SOCKS5: %s", stickySOCKS)
		}
		if showMultiPort {
			log.Println("")
		}
	}

	if showMultiPort {
		// Multi-port mode: each node has its own port
		log.Printf("🔌 多端口入口（%d 个节点）：", len(cfg.Nodes))
		log.Println("")
		for _, node := range cfg.Nodes {
			var auth string
			username := node.Username
			password := node.Password
			if username == "" {
				username = cfg.MultiPort.Username
				password = cfg.MultiPort.Password
			}
			if username != "" {
				auth = fmt.Sprintf("%s:%s@", username, password)
			}
			httpProxyURL := fmt.Sprintf("http://%s%s:%d", auth, cfg.MultiPort.Address, node.Port)
			socksProxyURL := fmt.Sprintf("socks5://%s%s:%d", auth, cfg.MultiPort.Address, node.Port)
			log.Printf("   [%d] %s", node.Port, node.Name)
			log.Printf("       HTTP:   %s", httpProxyURL)
			log.Printf("       SOCKS5: %s", socksProxyURL)
		}
	}

	log.Println("═══════════════════════════════════════════════════════════════")
	log.Println("")
}

// ---------------------------------------------------------------------------
// ShadowsocksR (SSR) URI parser
// ---------------------------------------------------------------------------
// SSR URI format: ssr://base64(host:port:protocol:method:obfs:base64(password)/?params)
// Params (base64-encoded values): obfsparam, protoparam, remarks, group

func buildShadowsocksROptions(rawURI string) (option.ShadowsocksROutboundOptions, error) {
	payload := strings.TrimPrefix(rawURI, "ssr://")
	payload = strings.TrimPrefix(payload, "SSR://")
	// Strip any fragment
	if idx := strings.Index(payload, "#"); idx != -1 {
		payload = payload[:idx]
	}
	payload = strings.TrimSpace(payload)

	decoded, err := base64Decode(payload)
	if err != nil {
		return option.ShadowsocksROutboundOptions{}, fmt.Errorf("解码 SSR Base64 内容失败: %w", err)
	}

	// Split main part and params: host:port:protocol:method:obfs:password_b64/?key=val&...
	mainPart := decoded
	paramStr := ""
	if idx := strings.Index(decoded, "/?"); idx != -1 {
		mainPart = decoded[:idx]
		paramStr = decoded[idx+2:]
	} else if idx := strings.Index(decoded, "/"); idx != -1 && idx == len(decoded)-1 {
		mainPart = decoded[:idx]
	}

	// Parse host:port:protocol:method:obfs:password_b64 (split from the RIGHT
	// because the host part may contain colons for IPv6)
	parts := strings.Split(mainPart, ":")
	if len(parts) < 6 {
		return option.ShadowsocksROutboundOptions{}, fmt.Errorf("SSR 格式无效：至少需要 6 个冒号分隔字段，实际为 %d 个", len(parts))
	}
	// Last 5 fields are fixed; everything before is the host (may contain colons).
	n := len(parts)
	host := strings.Join(parts[:n-5], ":")
	portStr := parts[n-5]
	protocol := parts[n-4]
	method := parts[n-3]
	obfs := parts[n-2]
	passwordB64 := parts[n-1]

	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return option.ShadowsocksROutboundOptions{}, fmt.Errorf("SSR 端口 %q 无效", portStr)
	}

	password, err := base64Decode(passwordB64)
	if err != nil {
		return option.ShadowsocksROutboundOptions{}, fmt.Errorf("解码 SSR 密码的 Base64 内容失败: %w", err)
	}

	opts := option.ShadowsocksROutboundOptions{
		ServerOptions: option.ServerOptions{Server: host, ServerPort: uint16(port)},
		Method:        method,
		Password:      password,
		Protocol:      protocol,
		Obfs:          obfs,
	}

	// Parse optional params (values are base64-encoded)
	if paramStr != "" {
		params, _ := url.ParseQuery(paramStr)
		if v := params.Get("obfsparam"); v != "" {
			if d, err := base64Decode(v); err == nil {
				opts.ObfsParam = d
			}
		}
		if v := params.Get("protoparam"); v != "" {
			if d, err := base64Decode(v); err == nil {
				opts.ProtocolParam = d
			}
		}
	}

	return opts, nil
}

// base64Decode tries standard, URL-safe, raw-standard and raw-URL-safe decodings.
func base64Decode(s string) (string, error) {
	s = strings.TrimRight(strings.TrimSpace(s), "=")
	// Pad to a multiple of 4 for standard decoders.
	padded := s
	if m := len(padded) % 4; m != 0 {
		padded += strings.Repeat("=", 4-m)
	}
	if b, err := base64.StdEncoding.DecodeString(padded); err == nil {
		return string(b), nil
	}
	if b, err := base64.URLEncoding.DecodeString(padded); err == nil {
		return string(b), nil
	}
	if b, err := base64.RawStdEncoding.DecodeString(s); err == nil {
		return string(b), nil
	}
	if b, err := base64.RawURLEncoding.DecodeString(s); err == nil {
		return string(b), nil
	}
	return "", fmt.Errorf("无法解码 Base64 内容 %q", s)
}

// ---------------------------------------------------------------------------
// Hysteria v1 URI parser
// ---------------------------------------------------------------------------
// hysteria://host:port?protocol=udp&auth=xxx&peer=sni&insecure=1&upmbps=N&downmbps=N&alpn=h3&obfs=xplus&obfsParam=xxx#name

func buildHysteriaOptions(u *url.URL, skipCertVerify bool) (option.HysteriaOutboundOptions, error) {
	server, port, err := hostPort(u, 443)
	if err != nil {
		return option.HysteriaOutboundOptions{}, err
	}

	query := u.Query()
	opts := option.HysteriaOutboundOptions{
		ServerOptions: option.ServerOptions{Server: server, ServerPort: uint16(port)},
	}

	// Auth string
	if auth := query.Get("auth"); auth != "" {
		opts.AuthString = auth
	}

	// Bandwidth
	if v := query.Get("upmbps"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			opts.UpMbps = n
		}
	}
	if v := query.Get("downmbps"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			opts.DownMbps = n
		}
	}

	// Obfuscation
	if v := query.Get("obfs"); v != "" {
		// Hysteria v1 obfs is just the obfs type ("xplus"); the param is separate.
		// sing-box uses a single obfs field for the password.
		obfsParam := query.Get("obfsParam")
		if obfsParam == "" {
			obfsParam = query.Get("obfs-password")
		}
		if obfsParam != "" {
			opts.Obfs = obfsParam
		} else {
			opts.Obfs = v
		}
	}

	// TLS
	tlsOptions := &option.OutboundTLSOptions{
		Enabled:    true,
		ServerName: server,
		Insecure:   skipCertVerify,
	}
	if sni := query.Get("peer"); sni != "" {
		tlsOptions.ServerName = sni
	} else if sni := query.Get("sni"); sni != "" {
		tlsOptions.ServerName = sni
	}
	if ins := query.Get("insecure"); ins == "1" || strings.EqualFold(ins, "true") {
		tlsOptions.Insecure = true
	}
	if alpn := query.Get("alpn"); alpn != "" {
		tlsOptions.ALPN = badoption.Listable[string](strings.Split(alpn, ","))
	}
	opts.OutboundTLSOptionsContainer = option.OutboundTLSOptionsContainer{TLS: tlsOptions}

	return opts, nil
}
