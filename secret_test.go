package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/guettli/kubenorm/normalize"
)

func TestFormatSecret(t *testing.T) {
	t.Parallel()

	in := `apiVersion: v1
kind: Secret
metadata:
  name: db
  namespace: shop
  uid: 1
  resourceVersion: "2"
  creationTimestamp: "2026-01-01T00:00:00Z"
  ownerReferences: [{apiVersion: v1, kind: X, name: x, uid: 3}]
  managedFields: [{manager: kubectl}]
  labels: {app: shop}
  annotations:
    kubectl.kubernetes.io/last-applied-configuration: '{"stringData":{"password":"s3cret"}}'
    objectset.rio.cattle.io/applied: copy-of-s3cret
    kapp.k14s.io/original: copy-of-s3cret
    team: shop
type: Opaque
data:
  password: czNjcmV0
  binary: AAEC
`

	tests := []struct {
		name          string
		keepBase64    bool
		want, notWant []string
	}{
		{
			name:    "stringData",
			want:    []string{"stringData:\n  password: s3cret\n", "binary: AAEC", "team: shop", "name: db", "namespace: shop", "app: shop"},
			notWant: []string{"uid", "resourceVersion", "creationTimestamp", "ownerReferences", "managedFields", "last-applied", "objectset", "kapp", "copy-of", "czNjcmV0"},
		},
		{
			name:       "base64",
			keepBase64: true,
			want:       []string{"password: czNjcmV0", "binary: AAEC"},
			notWant:    []string{"stringData", "uid", "last-applied"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj := mustDecode(t, in)

			err := formatSecret(obj, tt.keepBase64)
			if err != nil {
				t.Fatal(err)
			}

			var buf bytes.Buffer

			err = normalize.Encode(&buf, obj)
			if err != nil {
				t.Fatal(err)
			}

			got := buf.String()
			for _, w := range tt.want {
				if !strings.Contains(got, w) {
					t.Errorf("missing %q in:\n%s", w, got)
				}
			}

			for _, nw := range tt.notWant {
				if strings.Contains(got, nw) {
					t.Errorf("unexpected %q in:\n%s", nw, got)
				}
			}
		})
	}
}

func TestFormatSecret_MergesStringDataAndKeepsServiceAccountToken(t *testing.T) {
	t.Parallel()

	obj := mustDecode(t, `apiVersion: v1
kind: Secret
metadata:
  name: t
  namespace: n
  annotations: {kubernetes.io/service-account.name: ci}
type: kubernetes.io/service-account-token
immutable: true
data: {token: dG9rZW4=, user: b2xk}
stringData: {user: new}
`)

	err := formatSecret(obj, false)
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer

	err = normalize.Encode(&buf, obj)
	if err != nil {
		t.Fatal(err)
	}

	got := buf.String()
	for _, w := range []string{"token: token", "user: new", "immutable: true", "service-account.name: ci"} {
		if !strings.Contains(got, w) {
			t.Errorf("missing %q in:\n%s", w, got)
		}
	}

	if strings.Contains(got, "user: old") {
		t.Errorf("stringData did not win over data:\n%s", got)
	}
}
