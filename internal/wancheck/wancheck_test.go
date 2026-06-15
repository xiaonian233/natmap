package wancheck

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCheckTCPIfconfigOpen(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/port/25565" {
			t.Fatalf("path = %q, want /port/25565", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ip":"203.0.113.7","port":25565,"reachable":true}`))
	}))
	defer server.Close()

	checker := Checker{Client: server.Client(), IfconfigBaseURL: server.URL}
	result := checker.CheckTCP(context.Background(), &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 25565})

	if result.Status != StatusOpen {
		t.Fatalf("Status = %q, want %q", result.Status, StatusOpen)
	}
	if result.Service != serviceIfconfig {
		t.Fatalf("Service = %q, want %q", result.Service, serviceIfconfig)
	}
}

func TestCheckTCPIfconfigClosed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ip":"203.0.113.7","port":25565,"reachable":false}`))
	}))
	defer server.Close()

	checker := Checker{Client: server.Client(), IfconfigBaseURL: server.URL}
	result := checker.CheckTCP(context.Background(), &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 25565})

	if result.Status != StatusClosed {
		t.Fatalf("Status = %q, want %q", result.Status, StatusClosed)
	}
}

func TestCheckTCPIfconfigPublicIPMismatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ip":"198.51.100.9","port":25565,"reachable":true}`))
	}))
	defer server.Close()

	checker := Checker{Client: server.Client(), IfconfigBaseURL: server.URL}
	result := checker.CheckTCP(context.Background(), &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 25565})

	if result.Status != StatusUnknown {
		t.Fatalf("Status = %q, want %q", result.Status, StatusUnknown)
	}
	if result.Reason != ReasonPublicIPMismatch {
		t.Fatalf("Reason = %q, want %q", result.Reason, ReasonPublicIPMismatch)
	}
}

func TestCheckTCPFallsBackToTransmission(t *testing.T) {
	ifconfig := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}))
	defer ifconfig.Close()

	transmission := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/25565" {
			t.Fatalf("path = %q, want /25565", r.URL.Path)
		}
		_, _ = w.Write([]byte("1"))
	}))
	defer transmission.Close()

	checker := Checker{
		Client:              ifconfig.Client(),
		IfconfigBaseURL:     ifconfig.URL,
		TransmissionBaseURL: transmission.URL,
	}
	result := checker.CheckTCP(context.Background(), &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 25565})

	if result.Status != StatusOpen {
		t.Fatalf("Status = %q, want %q", result.Status, StatusOpen)
	}
	if result.Service != serviceTransmission {
		t.Fatalf("Service = %q, want %q", result.Service, serviceTransmission)
	}
}
