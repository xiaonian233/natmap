// Package wancheck checks whether a TCP port is reachable from the public
// Internet using lightweight public port-check services.
package wancheck

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

const (
	defaultTimeout             = 6 * time.Second
	defaultIfconfigBaseURL     = "https://ifconfig.co"
	defaultTransmissionBaseURL = "http://portcheck.transmissionbt.com"
	serviceIfconfig            = "ifconfig.co"
	serviceTransmission        = "transmission"
)

// Status is the public reachability result for a checked TCP port.
type Status string

const (
	// StatusOpen means at least one WAN checker could connect to the port.
	StatusOpen Status = "open"
	// StatusClosed means at least one WAN checker reached the host but the port was closed.
	StatusClosed Status = "closed"
	// StatusUnknown means the check could not produce a trustworthy answer.
	StatusUnknown Status = "unknown"
)

const (
	// ReasonPublicIPMismatch means the checker observed a different public IP
	// than the STUN endpoint being checked.
	ReasonPublicIPMismatch = "public-ip-mismatch"
	// ReasonUnavailable means all configured public checkers failed.
	ReasonUnavailable = "checkers-unavailable"
)

// Checker queries public TCP port-check services.
type Checker struct {
	Client              *http.Client
	IfconfigBaseURL     string
	TransmissionBaseURL string
}

// Result describes one public TCP port-check outcome.
type Result struct {
	Status    Status
	Service   string
	CheckedIP net.IP
	Reason    string
	Err       error
}

// NewChecker creates a checker that optionally binds outbound HTTP requests to
// sourceIP. Binding keeps the checker on the same LAN route used for STUN.
func NewChecker(sourceIP net.IP, timeout time.Duration) Checker {
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	dialer := &net.Dialer{Timeout: timeout}
	if sourceIP != nil && sourceIP.To4() != nil && !sourceIP.IsUnspecified() {
		dialer.LocalAddr = &net.TCPAddr{IP: cloneIP(sourceIP)}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = dialer.DialContext
	return Checker{
		Client: &http.Client{
			Timeout:   timeout,
			Transport: transport,
		},
		IfconfigBaseURL:     defaultIfconfigBaseURL,
		TransmissionBaseURL: defaultTransmissionBaseURL,
	}
}

// CheckTCP checks whether external is reachable from the public Internet.
func (c Checker) CheckTCP(ctx context.Context, external *net.TCPAddr) Result {
	if external == nil || external.Port <= 0 || external.Port > 65535 {
		return Result{Status: StatusUnknown, Reason: ReasonUnavailable, Err: fmt.Errorf("invalid TCP endpoint")}
	}
	client := c.httpClient()
	errs := make([]error, 0, 2)

	if strings.TrimSpace(c.IfconfigBaseURL) != "" {
		result, err := c.checkIfconfig(ctx, client, external)
		if err == nil || result.Reason == ReasonPublicIPMismatch {
			return result
		}
		errs = append(errs, err)
	}
	if strings.TrimSpace(c.TransmissionBaseURL) != "" {
		result, err := c.checkTransmission(ctx, client, external.Port)
		if err == nil {
			return result
		}
		errs = append(errs, err)
	}

	return Result{Status: StatusUnknown, Reason: ReasonUnavailable, Err: errors.Join(errs...)}
}

func (c Checker) httpClient() *http.Client {
	if c.Client != nil {
		return c.Client
	}
	return NewChecker(nil, defaultTimeout).Client
}

type ifconfigPortResponse struct {
	IP        string `json:"ip"`
	Port      int    `json:"port"`
	Reachable bool   `json:"reachable"`
}

func (c Checker) checkIfconfig(ctx context.Context, client *http.Client, external *net.TCPAddr) (Result, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, portURL(c.IfconfigBaseURL, external.Port), nil)
	if err != nil {
		return Result{}, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "natmap")

	resp, err := client.Do(req)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Result{}, fmt.Errorf("%s returned %s", serviceIfconfig, resp.Status)
	}

	var body ifconfigPortResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil {
		return Result{}, fmt.Errorf("decode %s response: %w", serviceIfconfig, err)
	}
	if body.Port != 0 && body.Port != external.Port {
		return Result{}, fmt.Errorf("%s checked unexpected port %d", serviceIfconfig, body.Port)
	}

	checkedIP := net.ParseIP(strings.TrimSpace(body.IP))
	if checkedIP != nil && external.IP != nil && external.IP.To4() != nil && !external.IP.IsUnspecified() && !checkedIP.Equal(external.IP) {
		return Result{
			Status:    StatusUnknown,
			Service:   serviceIfconfig,
			CheckedIP: checkedIP,
			Reason:    ReasonPublicIPMismatch,
		}, nil
	}

	status := StatusClosed
	if body.Reachable {
		status = StatusOpen
	}
	return Result{Status: status, Service: serviceIfconfig, CheckedIP: checkedIP}, nil
}

func (c Checker) checkTransmission(ctx context.Context, client *http.Client, port int) (Result, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, basePortURL(c.TransmissionBaseURL, port), nil)
	if err != nil {
		return Result{}, err
	}
	req.Header.Set("User-Agent", "natmap")

	resp, err := client.Do(req)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Result{}, fmt.Errorf("%s returned %s", serviceTransmission, resp.Status)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64))
	if err != nil {
		return Result{}, fmt.Errorf("read %s response: %w", serviceTransmission, err)
	}
	switch strings.TrimSpace(string(body)) {
	case "1":
		return Result{Status: StatusOpen, Service: serviceTransmission}, nil
	case "0":
		return Result{Status: StatusClosed, Service: serviceTransmission}, nil
	default:
		return Result{}, fmt.Errorf("unexpected %s response %q", serviceTransmission, strings.TrimSpace(string(body)))
	}
}

func portURL(base string, port int) string {
	return strings.TrimRight(strings.TrimSpace(base), "/") + "/" + fmt.Sprintf("port/%d", port)
}

func basePortURL(base string, port int) string {
	return strings.TrimRight(strings.TrimSpace(base), "/") + "/" + fmt.Sprintf("%d", port)
}

func cloneIP(ip net.IP) net.IP {
	if ip == nil {
		return nil
	}
	out := make(net.IP, len(ip))
	copy(out, ip)
	return out
}
