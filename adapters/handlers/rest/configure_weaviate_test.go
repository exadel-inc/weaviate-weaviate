//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package rest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCreateErrorResponseObject(t *testing.T) {
	testResults := createErrorResponseObject("error message 1", "error message 2")

	// check which type is used
	if typeName := reflect.TypeOf(testResults); typeName.Kind() == reflect.Pointer {
		if typeName.Elem().Name() != "ErrorResponse" {
			t.Error("Wrong struct used, should be ErrorResponse but is: ", typeName.Elem().Name())
		}
	} else {
		t.Error("Wrong struct used, should be ErrorResponse but is: ", typeName.Name())
	}
}

func TestConfigureTLSRestoresDefaultKeyExchanges(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	tests := []struct {
		name         string
		clientCurves []tls.CurveID
		expected     tls.CurveID
	}{
		{name: "default client negotiates hybrid post-quantum", expected: tls.X25519MLKEM768},
		{name: "X25519-only client", clientCurves: []tls.CurveID{tls.X25519}, expected: tls.X25519},
		{name: "P-256-only client", clientCurves: []tls.CurveID{tls.CurveP256}, expected: tls.CurveP256},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// mirrors the config built by the generated server.go (go-swagger <v0.37.0)
			serverCfg := &tls.Config{
				CurvePreferences: []tls.CurveID{tls.CurveP256},
				MinVersion:       tls.VersionTLS12,
				Certificates:     []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
			}
			configureTLS(serverCfg)

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer ln.Close()
			errCh := make(chan error, 1)
			go func() {
				conn, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{
					InsecureSkipVerify: true,
					CurvePreferences:   tt.clientCurves,
				})
				if err == nil {
					conn.Close()
				}
				errCh <- err
			}()

			conn, err := ln.Accept()
			require.NoError(t, err)
			server := tls.Server(conn, serverCfg)
			serverErr := server.Handshake()
			conn.Close()
			clientErr := <-errCh
			require.NoError(t, serverErr)
			require.NoError(t, clientErr)
			require.Equal(t, tt.expected, server.ConnectionState().CurveID)
		})
	}
}
