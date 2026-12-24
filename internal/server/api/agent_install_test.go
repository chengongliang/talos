package api

import (
	"Talos/conf"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestAgentInstallEndpointsAndSecurity(t *testing.T) {
	binDir := t.TempDir()
	amd64Bytes := []byte("#!/bin/sh\necho 'talos-agent 2.0.0'\n")
	arm64Bytes := []byte("#!/bin/sh\necho 'talos-agent 2.0.0 arm64'\n")
	if err := os.WriteFile(filepath.Join(binDir, "talos-agent-linux-amd64"), amd64Bytes, 0755); err != nil {
		t.Fatalf("write amd64 stub: %v", err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "talos-agent-linux-arm64"), arm64Bytes, 0755); err != nil {
		t.Fatalf("write arm64 stub: %v", err)
	}

	amd64Sum := sha256.Sum256(amd64Bytes)
	expectedAMD64SHA := hex.EncodeToString(amd64Sum[:])
	arm64Sum := sha256.Sum256(arm64Bytes)
	expectedARM64SHA := hex.EncodeToString(arm64Sum[:])

	cfg := &conf.ServerConf{
		HTTPAddr: "0.0.0.0:50050",
		GRPCAddr: "0.0.0.0:50052",
		Security: conf.SecurityConf{
			AuthToken: "super-secret-cluster-token",
			APIKey:    "admin-api-key",
		},
		AgentInstall: conf.AgentInstallConf{
			BinDir:            binDir,
			PublicGRPCAddr:    "10.0.0.12:30052",
			PublicDownloadURL: "https://devops.example.com",
		},
	}
	router := NewRouter(cfg, nil, nil, nil, nil, nil)

	// 1. install-info requires API key when configured
	req := httptest.NewRequest(http.MethodGet, "/api/v1/agents/install-info", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without api key, got %d", rec.Code)
	}

	// 2. install-info with valid API key returns metadata + auth_token
	req = httptest.NewRequest(http.MethodGet, "/api/v1/agents/install-info", nil)
	req.Header.Set("X-API-Key", "admin-api-key")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with api key, got %d: %s", rec.Code, rec.Body.String())
	}
	var info agentInstallInfoResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
		t.Fatalf("decode install-info: %v", err)
	}
	if !info.Bundled || len(info.BundledArches) != 2 || info.BundledArches[0] != "amd64" || info.BundledArches[1] != "arm64" {
		t.Fatalf("unexpected bundled info: %+v", info)
	}
	if info.Checksums["amd64"] != expectedAMD64SHA || info.Checksums["arm64"] != expectedARM64SHA {
		t.Fatalf("checksum mismatch: %+v", info.Checksums)
	}
	if info.DefaultGRPCAddr != "10.0.0.12:30052" || info.DefaultDownloadBase != "https://devops.example.com" {
		t.Fatalf("unexpected default addresses: %+v", info)
	}
	if !info.AuthTokenRequired || info.AuthToken != "super-secret-cluster-token" {
		t.Fatalf("expected auth_token to be returned for authenticated request, got %+v", info)
	}

	// 3. install.sh is publicly accessible, contains NO secrets, and passes bash -n
	req = httptest.NewRequest(http.MethodGet, "/api/v1/agents/install.sh", nil)
	req.Header.Set("X-Talos-Download-Path", "/api/v1/talos/agent/download")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected public 200 for install.sh, got %d", rec.Code)
	}
	script := rec.Body.String()
	if strings.Contains(script, "super-secret-cluster-token") || strings.Contains(script, "admin-api-key") {
		t.Fatal("install.sh must never embed cluster auth_token or api_key")
	}
	if !strings.Contains(script, "DEFAULT_GRPC_ADDR='10.0.0.12:30052'") {
		t.Fatalf("expected DEFAULT_GRPC_ADDR in script")
	}
	if !strings.Contains(script, "DOWNLOAD_PATH='/api/v1/talos/agent/download'") {
		t.Fatalf("expected custom X-Talos-Download-Path in script")
	}
	if !strings.Contains(script, "SHA256_AMD64='"+expectedAMD64SHA+"'") {
		t.Fatalf("expected embedded amd64 sha256 in script")
	}
	if bashPath, err := exec.LookPath("bash"); err == nil {
		cmd := exec.Command(bashPath, "-n")
		cmd.Stdin = strings.NewReader(script)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("rendered install.sh failed bash -n: %v\n%s", err, string(out))
		}
	}

	// 4. download endpoint serves binary + sha256 header & checksum mode without API key
	req = httptest.NewRequest(http.MethodGet, "/api/v1/agents/download?arch=amd64", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for binary download, got %d", rec.Code)
	}
	if rec.Header().Get("X-Content-SHA256") != expectedAMD64SHA {
		t.Fatalf("unexpected X-Content-SHA256 header: %q", rec.Header().Get("X-Content-SHA256"))
	}
	if rec.Body.String() != string(amd64Bytes) {
		t.Fatalf("downloaded bytes mismatch")
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/agents/download?arch=arm64&checksum=1", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Body.String(), expectedARM64SHA+"  talos-agent-linux-arm64") {
		t.Fatalf("unexpected checksum response: code=%d body=%q", rec.Code, rec.Body.String())
	}

	// Invalid arch -> 400
	req = httptest.NewRequest(http.MethodGet, "/api/v1/agents/download?arch=mips", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid arch, got %d", rec.Code)
	}
}

func TestAgentInstallNeverLeaksAuthTokenWithoutAPIKeyAndSanitizesHeaders(t *testing.T) {
	cfg := &conf.ServerConf{
		HTTPAddr: "0.0.0.0:50050",
		GRPCAddr: "0.0.0.0:50052",
		Security: conf.SecurityConf{
			AuthToken: "must-not-leak-without-api-key",
			APIKey:    "", // unauthenticated server HTTP
		},
		AgentInstall: conf.AgentInstallConf{
			BinDir: t.TempDir(), // empty dir -> bundled=false
		},
	}
	router := NewRouter(cfg, nil, nil, nil, nil, nil)

	// 1. install-info must NOT return auth_token when APIKey is empty
	req := httptest.NewRequest(http.MethodGet, "/api/v1/agents/install-info", nil)
	req.Host = "10.0.0.9:50050"
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var info agentInstallInfoResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
		t.Fatalf("decode install-info: %v", err)
	}
	if !info.AuthTokenRequired {
		t.Fatal("expected auth_token_required=true")
	}
	if info.AuthToken != "" {
		t.Fatalf("security violation: auth_token leaked when api_key is empty: %q", info.AuthToken)
	}
	if info.Bundled {
		t.Fatal("expected bundled=false for empty bin dir")
	}
	if info.DefaultGRPCAddr != "10.0.0.9:50052" {
		t.Fatalf("expected auto-derived grpc addr 10.0.0.9:50052, got %q", info.DefaultGRPCAddr)
	}

	// 2. Host header / download-path injection attempts must be stripped cleanly
	req = httptest.NewRequest(http.MethodGet, "/api/v1/agents/install.sh", nil)
	req.Header.Set("X-Forwarded-Host", "evil.local'; rm -rf /; '")
	req.Header.Set("X-Talos-Download-Path", "/api/v1/agents/download'; id; '")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	script := rec.Body.String()
	if strings.Contains(script, "evil.local") || strings.Contains(script, "rm -rf /") || strings.Contains(script, "; id;") {
		t.Fatal("header injection leaked into install.sh")
	}
	if !strings.Contains(script, "DOWNLOAD_PATH='/api/v1/agents/download'") {
		t.Fatal("expected invalid X-Talos-Download-Path to fall back safely")
	}

	// 3. Download when binary missing returns 404
	req = httptest.NewRequest(http.MethodGet, "/api/v1/agents/download?arch=amd64", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when binary missing, got %d", rec.Code)
	}
}
