// SPDX-FileCopyrightText: 2026 LeadToDeed Ltd
//
// SPDX-License-Identifier: Apache-2.0

package fakel2d

import (
	"bytes"
	"context"
	_ "embed"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	legacyrouter "github.com/getkin/kin-openapi/routers/legacy"
)

//go:embed l2d-openapi.json
var contract []byte

// validating checks every exchange against the published contract and
// keeps what it would not allow in ContractErrors. Routes the fake does not
// implement (501) are not checked: there is nothing of theirs to check.
func (f *Fake) validating(next http.Handler) http.Handler {
	doc, err := openapi3.NewLoader().LoadFromData(contract)
	if err != nil {
		panic(fmt.Sprintf("fakel2d: the contract does not load: %v", err))
	}
	// The document names the tenant host; the fake answers on any host.
	doc.Servers = openapi3.Servers{&openapi3.Server{URL: "/api/v1"}}
	router, err := legacyrouter.NewRouter(doc)
	if err != nil {
		panic(fmt.Sprintf("fakel2d: no router for the contract: %v", err))
	}
	opts := &openapi3filter.Options{AuthenticationFunc: openapi3filter.NoopAuthenticationFunc}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		route, params, err := router.FindRoute(r)
		if err != nil {
			f.contractError("%s %s: not in the contract: %v", r.Method, r.URL.Path, err)
			next.ServeHTTP(w, r)
			return
		}
		in := &openapi3filter.RequestValidationInput{Request: r.Clone(context.Background()), PathParams: params, Route: route, Options: opts}
		in.Request.Body = io.NopCloser(bytes.NewReader(body))
		if err = openapi3filter.ValidateRequest(context.Background(), in); err != nil {
			f.contractError("%s %s: request: %v", r.Method, r.URL.Path, err)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		rec := httptest.NewRecorder()
		next.ServeHTTP(rec, r)
		for k, v := range rec.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
		if rec.Code == http.StatusNotImplemented || r.Context().Err() != nil {
			return // nothing of ours to check, or nobody left to answer
		}
		out := &openapi3filter.ResponseValidationInput{RequestValidationInput: in, Status: rec.Code,
			Header: rec.Header(), Body: io.NopCloser(bytes.NewReader(rec.Body.Bytes())), Options: opts}
		if err = openapi3filter.ValidateResponse(context.Background(), out); err != nil {
			f.contractError("%s %s: response %d: %v", r.Method, r.URL.Path, rec.Code, err)
		}
	})
}

// AllowContract lets a test break the contract on purpose: violations whose
// text contains s are not kept.
func (f *Fake) AllowContract(s string) {
	f.contractMu.Lock()
	defer f.contractMu.Unlock()
	f.allowed = append(f.allowed, s)
}

func (f *Fake) contractError(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	f.contractMu.Lock()
	defer f.contractMu.Unlock()
	for _, a := range f.allowed {
		if strings.Contains(msg, a) {
			return
		}
	}
	f.ContractErrors = append(f.ContractErrors, msg)
}
