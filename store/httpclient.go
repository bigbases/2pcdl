package store

import (
	"net"
	"net/http"
	"time"
)

// SharedClient is the HTTP client the engine adapters use by default. It
// keeps up to 512 idle connections per engine endpoint, so concurrent
// requests reuse connections instead of opening a new one each time.
// net/http's default keeps only two idle connections per host; under tens
// of concurrent requests that opens a connection per request and fills the
// host's ephemeral ports with TIME_WAIT sockets.
var SharedClient = &http.Client{Transport: &http.Transport{
	Proxy:               http.ProxyFromEnvironment,
	DialContext:         (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	MaxIdleConns:        1024,
	MaxIdleConnsPerHost: 512,
	IdleConnTimeout:     90 * time.Second,
}}
