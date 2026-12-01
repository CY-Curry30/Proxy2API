package project

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"Proxy2API/internal/builder"
	"Proxy2API/internal/config"
	"Proxy2API/internal/monitor"
	"Proxy2API/internal/outbound/pool"
	box "github.com/sagernet/sing-box"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"
)

func (r *Registry) TestUpstream(ctx context.Context, u config.UpstreamProxy) monitor.UpstreamTestResult {
	target := r.SystemSettings().LatencyTest.Target
	result := monitor.UpstreamTestResult{Fingerprint: u.Fingerprint(), Target: target, TestedAt: time.Now().UTC()}
	if u.Disabled {
		result.Error = "请先设置前置代理"
		return result
	}
	if err := u.Validate(); err != nil {
		result.Error = err.Error()
		return result
	}
	if err := builder.RejectLocalProxyLoop(u, r.ports.ReservedPorts("")); err != nil {
		result.Error = err.Error()
		return result
	}
	status, latency, err := testProxyEndpoint(ctx, u, target)
	result.StatusCode = status
	result.LatencyMS = latency.Milliseconds()
	result.OK = err == nil
	result.Error = config.RedactProxyError(err, u.URI)
	return result
}

// testProxyEndpoint uses the same protocol builder as production. No listener,
// pool health state, subscription fetch, or existing runtime is touched.
func testProxyEndpoint(ctx context.Context, u config.UpstreamProxy, target string) (int, time.Duration, error) {
	outbound, err := builder.BuildProxyOutbound("test-upstream", u.URI, u.SkipCertVerify)
	if err != nil {
		return 0, 0, err
	}
	return testProxyOutbounds(ctx, []option.Outbound{outbound}, outbound.Tag, target, false)
}

// Reuse the business builder and both monitor probes for an offline project,
// with a single outbound member and no listeners or persisted runtime state.
func probeIsolatedRoute(ctx context.Context, node config.NodeConfig, upstream config.UpstreamProxy, project *config.Config, trace bool) (monitor.ProbeResult, error) {
	cfg := &config.Config{Mode: "pool", Nodes: []config.NodeConfig{node}, SkipCertVerify: project.SkipCertVerify}
	if upstream.URI != "" && !upstream.Disabled {
		cfg.Upstreams.Nodes = map[string]config.UpstreamProxy{node.StateID(): upstream}
	}
	opts, err := builder.Build(cfg)
	if err != nil {
		return monitor.ProbeResult{}, err
	}
	opts.Inbounds, opts.Experimental = nil, nil
	opts.Log = &option.LogOptions{Disabled: true}
	manager, err := monitor.NewManager(monitor.Config{ProbeTarget: project.ProbeTargetOrDefault(), SkipCertVerify: cfg.SkipCertVerify, ProbeTimeout: project.ProbeTimeoutOrDefault()})
	if err != nil {
		return monitor.ProbeResult{}, err
	}
	defer manager.Stop()
	registry := include.OutboundRegistry()
	pool.Register(registry)
	ctx = box.Context(ctx, include.InboundRegistry(), registry, include.EndpointRegistry(), include.DNSTransportRegistry(), include.ServiceRegistry(), include.CertificateProviderRegistry())
	ctx = pool.ContextWithSharedStateStore(monitor.ContextWith(ctx, manager), pool.NewSharedStateStore())
	instance, err := box.New(box.Options{Context: ctx, Options: opts})
	if err != nil {
		return monitor.ProbeResult{}, err
	}
	defer instance.Close()
	if err := instance.Start(); err != nil {
		return monitor.ProbeResult{}, err
	}
	nodes := manager.Snapshot()
	if len(nodes) != 1 {
		return monitor.ProbeResult{}, fmt.Errorf("未找到目标节点")
	}
	if trace {
		return manager.TraceNode(ctx, nodes[0].Tag)
	}
	return manager.ProbeConnectivity(ctx, nodes[0].Tag)
}

func testProxyOutbounds(ctx context.Context, outbounds []option.Outbound, final, target string, insecure bool) (int, time.Duration, error) {
	ctx = box.Context(ctx, include.InboundRegistry(), include.OutboundRegistry(), include.EndpointRegistry(), include.DNSTransportRegistry(), include.ServiceRegistry(), include.CertificateProviderRegistry())
	instance, err := box.New(box.Options{Context: ctx, Options: option.Options{
		Log:       &option.LogOptions{Disabled: true},
		DNS:       &option.DNSOptions{RawDNSOptions: option.RawDNSOptions{Servers: []option.DNSServerOptions{{Type: C.DNSTypeLocal, Tag: "local", Options: &option.LocalDNSServerOptions{}}}, Final: "local"}},
		Outbounds: outbounds,
		Route:     &option.RouteOptions{Final: final, DefaultDomainResolver: &option.DomainResolveOptions{Server: "local"}},
	}})
	if err != nil {
		return 0, 0, err
	}
	defer instance.Close()
	if err := instance.Start(); err != nil {
		return 0, 0, err
	}
	dialer, ok := instance.Outbound().Outbound(final)
	if !ok {
		return 0, 0, fmt.Errorf("前置测试出站未建立")
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, M.ParseSocksaddr(address))
		},
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: insecure},
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		DisableKeepAlives:     true,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, 0, err
	}
	started := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return 0, time.Since(started), err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return resp.StatusCode, time.Since(started), err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return resp.StatusCode, time.Since(started), fmt.Errorf("测试目标返回 HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, time.Since(started), nil
}
