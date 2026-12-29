// Independent synthetic Flink REST + SQL Gateway v2 over TLS1.3 loopback.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const S = "12345678-1234-1234-1234-123456789abc"
const O = "abcdef01-1234-1234-1234-123456789abc"
const J = "0123456789abcdef0123456789abcdef"
const SP = "/v2/sessions/" + S
const OP = SP + "/operations/" + O
const Q = OP + "/result/"
const Jobs = `{"jobs":[{"jid":"` + J + `","name":"茶","state":"RUNNING"}]}`
const Payload = `{"resultType":"PAYLOAD","nextResultUri":"` + Q + `1?rowFormat=JSON","results":{"columns":[{"name":"id","logicalType":{"type":"BIGINT","nullable":false}},{"name":"price","logicalType":{"type":"DECIMAL","nullable":false,"precision":10,"scale":4}}],"data":[{"kind":"INSERT","fields":[9007199254740993,-123.4500]}]}}`

type Step struct{ Method, Path, Body, Reply string }

func happy() []Step {
	return []Step{
		{"GET", "/jobs/overview", "", Jobs}, {"GET", "/jobs/" + J, "", `{"jid":"` + J + `"}`}, {"GET", "/jobs/" + J + "/checkpoints", "", `{"counts":{"completed":0}}`},
		{"POST", "/v2/sessions", "{}", `{"sessionHandle":"` + S + `"}`}, {"POST", SP + "/statements", `{"statement":"SELECT '茶' AS quoted"}`, `{"operationHandle":"` + O + `"}`},
		{"GET", OP + "/status", "", `{"status":"RUNNING"}`}, {"GET", Q + "0?rowFormat=JSON", "", `{"resultType":"NOT_READY","nextResultUri":"` + Q + `0?rowFormat=JSON"}`},
		{"GET", Q + "0?rowFormat=JSON", "", Payload}, {"GET", Q + "1?rowFormat=JSON", "", `{"resultType":"EOS","nextResultUri":null}`},
		{"DELETE", OP + "/close", "", `{"status":"CLOSED"}`}, {"DELETE", SP, "", `{"status":"CLOSED"}`},
	}
}
func peer(raw *net.TCPConn, cfg *tls.Config, mode string, step Step) error {
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(3 * time.Second))
	conn := tls.Server(raw, cfg)
	err := conn.Handshake()
	if mode == "wrong_ca" || mode == "wrong_name" {
		if err != nil {
			return nil
		}
		return fmt.Errorf("unexpected trusted handshake")
	}
	if err != nil {
		return err
	}
	if conn.ConnectionState().Version != tls.VersionTLS13 || conn.ConnectionState().NegotiatedProtocol != "http/1.1" {
		return fmt.Errorf("TLS/ALPN mismatch")
	}
	req, err := http.ReadRequest(bufio.NewReader(conn))
	if err != nil {
		return err
	}
	defer req.Body.Close()
	token := "Bearer synthetic-fixture-token"
	if mode == "anonymous" {
		token = ""
	}
	if req.Method != step.Method || req.URL.RequestURI() != step.Path || req.Header.Get("Authorization") != token || req.Header.Get("Accept") != "application/json" || req.ContentLength > 8192 {
		return fmt.Errorf("request policy mismatch")
	}
	body, err := io.ReadAll(io.LimitReader(req.Body, 8193))
	if err != nil {
		return err
	}
	if len(body) > 0 && req.Header.Get("Content-Type") != "application/json" {
		return fmt.Errorf("wrong media")
	}
	if step.Body == "" {
		if len(body) != 0 {
			return fmt.Errorf("unexpected body")
		}
	} else {
		var got, want map[string]string
		if json.Unmarshal(body, &got) != nil || json.Unmarshal([]byte(step.Body), &want) != nil || len(got) != len(want) {
			return fmt.Errorf("wrong JSON statement")
		}
		for k, v := range want {
			if got[k] != v {
				return fmt.Errorf("wrong statement field")
			}
		}
	}
	write := func(v string) error { _, e := io.WriteString(conn, v); return e }
	reply := func(status, headers, payload string) error {
		return write("HTTP/1.1 " + status + "\r\n" + headers + "Content-Length: " + strconv.Itoa(len(payload)) + "\r\n\r\n" + payload)
	}
	switch mode {
	case "happy", "anonymous", "wrong_page", "skip_token", "wrong_job", "bad_close", "bad_handle":
		err = reply("200 OK", "Content-Type: application/json\r\n", step.Reply)
	case "redirect":
		err = reply("307 Temporary Redirect", "Location: https://wrong.example.test/\r\n", "")
	case "duplicate":
		err = reply("200 OK", "", `{"sessionHandle":"`+S+`","s\u0065ssionHandle":"`+S+`"}`)
	case "status":
		err = reply("500 Internal Server Error", "", "PRIVATE_SERVER_ERROR")
	case "coding":
		err = reply("200 OK", "Content-Encoding: gzip\r\n", step.Reply)
	case "overcap":
		err = reply("200 OK", "", `{"sessionHandle":"`+S+`","extra":"`+strings.Repeat("x", 8192)+`"}`)
	case "truncated":
		err = write("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{}")
		return err
	case "timeout":
		time.Sleep(250 * time.Millisecond)
	default:
		return fmt.Errorf("unknown scenario")
	}
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}
func steps(mode string) []Step {
	switch mode {
	case "happy":
		return happy()
	case "anonymous":
		return []Step{{"GET", "/jobs/overview", "", Jobs}}
	case "wrong_page":
		return []Step{{"GET", Q + "0?rowFormat=JSON", "", `{"resultType":"PAYLOAD","nextResultUri":"https://other.invalid` + Q + `1","results":{"columns":[],"data":[]}}`}}
	case "skip_token":
		return []Step{{"GET", Q + "0?rowFormat=JSON", "", `{"resultType":"PAYLOAD","nextResultUri":"` + Q + `2","results":{"columns":[],"data":[]}}`}}
	case "wrong_job":
		return []Step{{"GET", "/jobs/" + J, "", `{"jid":"ffffffffffffffffffffffffffffffff"}`}}
	case "bad_close":
		return []Step{{"DELETE", SP, "", `{"status":"RUNNING"}`}}
	case "bad_handle":
		return []Step{{"POST", "/v2/sessions", "{}", `{"sessionHandle":"../"}`}}
	default:
		return []Step{{"POST", "/v2/sessions", "{}", `{"sessionHandle":"` + S + `"}`}}
	}
}
func run(bin, mode string, cfg *tls.Config) error {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return err
	}
	defer listener.Close()
	noDial := mode == "insecure" || mode == "bad_auth" || mode == "bad_id"
	_ = listener.SetDeadline(time.Now().Add(4 * time.Second))
	if noDial {
		_ = listener.SetDeadline(time.Now().Add(300 * time.Millisecond))
	}
	done := make(chan error, 1)
	go func() {
		if noDial {
			c, e := listener.AcceptTCP()
			if e == nil {
				c.Close()
				done <- fmt.Errorf("unexpected preflight dial")
			} else if v, ok := e.(net.Error); ok && v.Timeout() {
				done <- nil
			} else {
				done <- e
			}
			return
		}
		for _, step := range steps(mode) {
			c, e := listener.AcceptTCP()
			if e != nil {
				done <- e
				return
			}
			if e = peer(c, cfg, mode, step); e != nil {
				done <- e
				return
			}
		}
		_ = listener.SetDeadline(time.Now().Add(80 * time.Millisecond))
		c, e := listener.AcceptTCP()
		if e == nil {
			c.Close()
			done <- fmt.Errorf("unexpected replay/poll")
			return
		}
		if v, ok := e.(net.Error); !ok || !v.Timeout() {
			done <- e
			return
		}
		done <- nil
	}()
	ca := "/bench/ca.der"
	if mode == "wrong_ca" {
		ca = "/bench/wrong.der"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, mode, listener.Addr().String(), ca)
	output, e := cmd.CombinedOutput()
	if e != nil {
		return fmt.Errorf("client %s: %v", mode, e)
	}
	if string(output) != "PASS "+mode+"\n" {
		return fmt.Errorf("unexpected client receipt %s", mode)
	}
	if e = <-done; e != nil {
		return e
	}
	fmt.Println(mode, "PASS")
	return nil
}
func main() {
	if len(os.Args) != 2 {
		panic("client required")
	}
	cert, err := tls.LoadX509KeyPair("/bench/server.pem", "/bench/server.key")
	if err != nil {
		panic(err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}}
	for _, mode := range []string{"happy", "anonymous", "wrong_ca", "wrong_name", "insecure", "bad_auth", "bad_id", "redirect", "duplicate", "status", "coding", "overcap", "truncated", "timeout", "wrong_page", "skip_token", "wrong_job", "bad_close", "bad_handle"} {
		if err = run(os.Args[1], mode, cfg); err != nil {
			panic(err)
		}
	}
}
