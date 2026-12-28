// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package snapstore_test

import (
	"bytes"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/gardener/etcd-backup-restore/pkg/snapstore"
	brtypes "github.com/gardener/etcd-backup-restore/pkg/types"

	"github.com/gophercloud/gophercloud/openstack/objectstorage/v1/objects"
	th "github.com/gophercloud/gophercloud/testhelper"
	fake "github.com/gophercloud/gophercloud/testhelper/client"
	"github.com/sirupsen/logrus"
)

var objectMapMutex sync.Mutex

// initializeMockSwiftServer registers the handlers for different operation on swift
func initializeMockSwiftServer(t *testing.T) {
	th.Mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		th.TestHeader(t, r, "X-Auth-Token", fake.TokenID)
		switch r.Method {
		case "GET":
			th.TestMethod(t, r, "GET")
			object := parseObjectNamefromURL(r.URL)
			logrus.Printf("Received get request for object %s", object)
			if len(object) == 0 {
				handleListObjectNames(w, r)
			} else {
				handleDownloadObject(w, r)
			}
		case "PUT":
			th.TestMethod(t, r, "PUT")
			handleCreateTextObject(w, r)
		case "DELETE":
			th.TestMethod(t, r, "DELETE")
			// for backwards compatibility
			if r.URL.RawQuery == "bulk-delete=true" {
				handleBulkDeleteObject(w, r)
			}
			handleDeleteObject(w, r)
		case "POST":
			th.TestMethod(t, r, "POST")
			if r.URL.RawQuery == "bulk-delete=true" {
				handleBulkDeleteObject(w, r)
			}
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
}

// handleCreateTextObject creates an HTTP handler at `/testContainer/testObject` on the test handler mux
// that responds with a `Create` response.
func handleCreateTextObject(w http.ResponseWriter, r *http.Request) {
	var (
		content []byte
		err     error
	)
	key := parseObjectNamefromURL(r.URL)
	if len(key) == 0 {
		logrus.Errorf("object name cannot be empty")
		w.WriteHeader(http.StatusBadRequest)
	}

	if len(r.Header.Get("X-Object-Manifest")) == 0 {
		// segment object
		buf := new(bytes.Buffer)
		if _, err = io.Copy(buf, r.Body); err != nil {
			logrus.Errorf("failed to read content %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		content = buf.Bytes()
		objectMapMutex.Lock()
		objectMap[key] = &content
		objectMapMutex.Unlock()
	} else {
		// manifest object
		content = make([]byte, 0)
		objectMapMutex.Lock()
		objectMap[key] = &content
		objectMapMutex.Unlock()
	}

	hash := md5.New()
	_, _ = hash.Write(content)
	localChecksum := hash.Sum(nil)
	w.Header().Set("ETag", fmt.Sprintf("%x", localChecksum))
	w.WriteHeader(http.StatusCreated)
}

// handleDownloadObject creates an HTTP handler at `/testContainer/testObject` on the test handler mux that
// responds with a `Download` response.
func handleDownloadObject(w http.ResponseWriter, r *http.Request) {
	objectMapMutex.Lock()
	defer objectMapMutex.Unlock()

	prefix := parseObjectNamefromURL(r.URL)
	var contents []byte
	var sortedKeys []string
	for key := range objectMap {
		if strings.HasPrefix(key, prefix) {
			sortedKeys = append(sortedKeys, key)
		}
	}

	// append segment objects in order
	sort.Strings(sortedKeys)
	for _, key := range sortedKeys {
		data := *objectMap[key]
		contents = append(contents, data...)
	}

	_, _ = w.Write(contents)
}

// handleListObjectNames creates an HTTP handler at `/testContainer` on the test handler mux that
// responds with a `List` response when only object names are requested.
func handleListObjectNames(w http.ResponseWriter, r *http.Request) {
	objectMapMutex.Lock()
	defer objectMapMutex.Unlock()

	marker := r.URL.Query().Get("marker")
	// To store the keys in slice in sorted order
	var keys, contents []string
	for k := range objectMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, key := range keys {
		if strings.Compare(key, marker) > 0 {
			contents = append(contents, key)
		}
	}
	w.Header().Set("X-Container-Object-Count", fmt.Sprint(len(contents)))
	w.Header().Set("Content-Type", "text/plain")
	list := strings.Join(contents, "\n")
	_, _ = w.Write([]byte(list))
}

// handleDeleteObject creates an HTTP handler at `/testContainer/testObject` on the test handler mux that
// responds with a `Delete` response.
func handleDeleteObject(w http.ResponseWriter, r *http.Request) {
	objectMapMutex.Lock()
	defer objectMapMutex.Unlock()
	key := parseObjectNamefromURL(r.URL)
	if _, ok := objectMap[key]; ok {
		delete(objectMap, key)
		w.WriteHeader(http.StatusNoContent)
	} else {
		w.WriteHeader(http.StatusNotFound)
	}
}

// handleBulkDeleteObject creates an HTTP handler at `/testContainer/testObject` on the test handler mux that
// responds with a `Delete` response.
func handleBulkDeleteObject(w http.ResponseWriter, r *http.Request) {
	objectMapMutex.Lock()
	defer objectMapMutex.Unlock()

	var bulkDeleteResponse objects.BulkDeleteResponse

	buf := new(bytes.Buffer)
	if _, err := io.Copy(buf, r.Body); err != nil {
		errorMessage := fmt.Sprintf("failed to read content %v", err)
		logrus.Errorln(errorMessage)
		bulkDeleteResponse.Errors = append(bulkDeleteResponse.Errors, []string{errorMessage})
		marshalledResponse, _ := json.Marshal(bulkDeleteResponse)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(marshalledResponse)
		return
	}

	segmentObjects := strings.Split(strings.TrimSpace(buf.String()), "\n")
	for _, segmentObject := range segmentObjects {
		segmentObject = "/" + segmentObject
		// objects.BulkDelete() internally calls url.QueryEscape
		unescapedQueryForObject, err := url.QueryUnescape(segmentObject)

		var errorStrings []string
		if err != nil {
			errorMessage := fmt.Sprintf("failed to unescape url %v", err)
			logrus.Errorln(errorMessage)
			errorStrings = append(errorStrings, errorMessage)
		}

		key := parseObjectNamefromURL(&url.URL{Path: unescapedQueryForObject})
		if _, ok := objectMap[key]; ok {
			delete(objectMap, key)
			bulkDeleteResponse.NumberDeleted++
		} else {
			errorMessage := fmt.Sprintf("Resource not found: %s", segmentObject)
			logrus.Errorln(errorMessage)
			bulkDeleteResponse.NumberNotFound++
			errorStrings = append(errorStrings, errorMessage)
		}
		bulkDeleteResponse.Errors = append(bulkDeleteResponse.Errors, errorStrings)
	}

	marshalledResponse, _ := json.Marshal(bulkDeleteResponse)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(marshalledResponse)
}

// swiftCredentialDirFiles returns the files of a password based Swift credential directory.
func swiftCredentialDirFiles(authURL string, extra map[string]string) map[string]string {
	files := map[string]string{
		"authURL":    authURL,
		"tenantName": "tenant",
		"domainName": "domain",
		"username":   "user",
		"password":   "secret",
	}
	for k, v := range extra {
		files[k] = v
	}
	return files
}

// writeSwiftCredentialFiles writes the given files into a new temporary directory and returns its path.
func writeSwiftCredentialFiles(t *testing.T, files map[string]string) string {
	t.Helper()

	dir := t.TempDir()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatalf("failed to write %s: %v", name, err)
		}
	}
	return dir
}

// resetSwiftEnv makes sure that Swift credentials from the environment of the test runner do not leak into the tests
// and that environment variables set by the code under test are restored afterwards.
func resetSwiftEnv(t *testing.T) {
	t.Helper()

	for _, name := range []string{
		"OPENSTACK_APPLICATION_CREDENTIALS", "OPENSTACK_APPLICATION_CREDENTIALS_JSON",
		"SOURCE_OS_OPENSTACK_APPLICATION_CREDENTIALS", "SOURCE_OS_OPENSTACK_APPLICATION_CREDENTIALS_JSON",
		"OS_TENANT_NAME", "OS_REGION_NAME",
	} {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatalf("failed to unset %s: %v", name, err)
		}
	}
}

// newFakeKeystone returns a Keystone v3 server whose service catalog only contains an object storage endpoint of the
// given service type.
func newFakeKeystone(t *testing.T, serviceType string) *httptest.Server {
	t.Helper()

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v3/auth/tokens" {
			http.NotFound(w, r)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Subject-Token", "token")
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"token":{
			"methods":["password"],
			"expires_at":"2099-01-01T00:00:00.000000Z",
			"user":{"id":"user-id","name":"user","domain":{"id":"domain-id","name":"domain"}},
			"project":{"id":"project-id","name":"tenant","domain":{"id":"domain-id","name":"domain"}},
			"catalog":[{"type":%q,"id":"swift-id","name":"swift","endpoints":[
				{"id":"endpoint-id","interface":"public","region":"region-1","region_id":"region-1","url":%q}
			]}]
		}}`, serviceType, server.URL+"/swift/v1")
	}))
	t.Cleanup(server.Close)

	return server
}

// TestNewSwiftSnapStoreObjectStorageServiceType verifies that the optional objectStorageServiceType in the Swift
// credentials is used to look up the object storage endpoint in the Keystone service catalog, and that the default
// service type ("object-store") is kept if it is not configured.
func TestNewSwiftSnapStoreObjectStorageServiceType(t *testing.T) {
	const catalogError = "No suitable endpoint could be found in the service catalog"

	appCredentialFiles := func(authURL string) map[string]string {
		return map[string]string{
			"authURL":                     authURL,
			"tenantName":                  "tenant",
			"domainName":                  "domain",
			"applicationCredentialID":     "id",
			"applicationCredentialName":   "name",
			"applicationCredentialSecret": "secret",
			"objectStorageServiceType":    "object-store-ceph",
		}
	}
	jsonCredentials := func(authURL, serviceType string) string {
		extra := ""
		if serviceType != "" {
			extra = fmt.Sprintf(`,"objectStorageServiceType":%q`, serviceType)
		}
		return fmt.Sprintf(`{"authURL":%q,"tenantName":"tenant","domainName":"domain","username":"user","password":"secret"%s}`, authURL, extra)
	}

	tests := []struct {
		credentialsDir func(authURL string) map[string]string // credential directory files (OPENSTACK_APPLICATION_CREDENTIALS)
		credentialJSON func(authURL string) string            // JSON credential file (OPENSTACK_APPLICATION_CREDENTIALS_JSON)
		name           string
		catalogType    string
		wantErr        bool
	}{
		{
			name:        "default service type is kept if not configured",
			catalogType: "object-store",
			credentialsDir: func(authURL string) map[string]string {
				return swiftCredentialDirFiles(authURL, nil)
			},
		},
		{
			name:        "not configured and not in the catalog",
			catalogType: "object-store-ceph",
			credentialsDir: func(authURL string) map[string]string {
				return swiftCredentialDirFiles(authURL, nil)
			},
			wantErr: true,
		},
		{
			name:        "configured in the credential directory",
			catalogType: "object-store-ceph",
			credentialsDir: func(authURL string) map[string]string {
				return swiftCredentialDirFiles(authURL, map[string]string{"objectStorageServiceType": "object-store-ceph"})
			},
		},
		{
			name:        "configured in the credential directory with surrounding whitespace",
			catalogType: "object-store-ceph",
			credentialsDir: func(authURL string) map[string]string {
				return swiftCredentialDirFiles(authURL, map[string]string{"objectStorageServiceType": " object-store-ceph\n"})
			},
		},
		{
			name:           "configured in the credential directory with application credentials",
			catalogType:    "object-store-ceph",
			credentialsDir: appCredentialFiles,
		},
		{
			name:        "configured but different from the catalog",
			catalogType: "object-store-ceph",
			credentialsDir: func(authURL string) map[string]string {
				return swiftCredentialDirFiles(authURL, map[string]string{"objectStorageServiceType": "something-else"})
			},
			wantErr: true,
		},
		{
			name:           "configured in the JSON credential file",
			catalogType:    "object-store-ceph",
			credentialJSON: func(authURL string) string { return jsonCredentials(authURL, "object-store-ceph") },
		},
		{
			name:           "configured in the JSON credential file with surrounding whitespace",
			catalogType:    "object-store-ceph",
			credentialJSON: func(authURL string) string { return jsonCredentials(authURL, " object-store-ceph\n") },
		},
		{
			name:           "not configured in the JSON credential file and not in the catalog",
			catalogType:    "object-store-ceph",
			credentialJSON: func(authURL string) string { return jsonCredentials(authURL, "") },
			wantErr:        true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resetSwiftEnv(t)
			keystone := newFakeKeystone(t, tc.catalogType)
			authURL := keystone.URL + "/v3"

			if tc.credentialsDir != nil {
				t.Setenv("OPENSTACK_APPLICATION_CREDENTIALS", writeSwiftCredentialFiles(t, tc.credentialsDir(authURL)))
			} else {
				dir := writeSwiftCredentialFiles(t, map[string]string{"credentials.json": tc.credentialJSON(authURL)})
				t.Setenv("OPENSTACK_APPLICATION_CREDENTIALS_JSON", filepath.Join(dir, "credentials.json"))
			}

			_, err := snapstore.NewSwiftSnapStore(&brtypes.SnapstoreConfig{Container: "bucket", Prefix: "prefix", TempDir: t.TempDir()})
			switch {
			case tc.wantErr && err == nil:
				t.Fatal("expected an error, got none")
			case tc.wantErr && !strings.Contains(err.Error(), catalogError):
				t.Fatalf("expected the service catalog error %q, got: %v", catalogError, err)
			case !tc.wantErr && err != nil:
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
