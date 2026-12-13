// Guard replacements and retirements against stale edits and repeated delivery.

package httpapi

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/WarriorIcon/go-orchestration-engine/internal/cluster"
)

var (
	serviceName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
	fieldName   = regexp.MustCompile(`^[a-z]+$`)
	errReplay   = errors.New("already committed")
)

type rejection struct {
	code    int
	message string
}

func (e *rejection) Error() string { return e.message }

type acceptance struct {
	UID        string
	Generation int64
}

func tag(uid string, generation int64) string {
	return fmt.Sprintf(`"%s-g%d"`, uid, generation)
}

func mutate(w http.ResponseWriter, r *http.Request, store Store) {
	name, key := r.PathValue("name"), r.Header.Get("Idempotency-Key")
	if !serviceName.MatchString(name) {
		problem(w, 400, "a lowercase service name is required")
		return
	}
	if key == "" || len(key) > 128 || len(r.Header.Values("Idempotency-Key")) != 1 {
		problem(w, 400, "expected one Idempotency-Key up to 128 bytes")
		return
	}
	match, create := r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
	if len(r.Header.Values("If-Match")) > 1 || len(r.Header.Values("If-None-Match")) > 1 || (match != "" && create != "") {
		problem(w, 400, "provide only one precondition")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
	if err != nil {
		problem(w, 413, "cannot read request within 8 KiB")
		return
	}
	input := fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s", r.Method, name, match, create, body)
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(input)))
	var accepted acceptance
	var status int
	err = store.Update(r.Context(), func(s *cluster.State) error {
		// This lab has a single project and one operator identity.
		if previous, ok := s.Requests[key]; ok {
			if previous.Hash != hash {
				return &rejection{409, "key already used for a different request"}
			}
			if err := json.Unmarshal([]byte(previous.Body), &accepted); err != nil {
				return err
			}
			status = previous.Status
			return errReplay
		}
		item := s.Find(name)
		if match == "" && create == "" {
			return &rejection{428, "use If-None-Match: * to create or If-Match with the current tag to edit"}
		}
		if item == nil {
			if create != "*" || r.Method != http.MethodPut {
				return &rejection{412, "workload does not exist"}
			}
			var id [10]byte
			rand.Read(id[:])
			item = &cluster.Workload{Name: name, UID: fmt.Sprintf("u%x", id)}
			status = http.StatusCreated
		} else {
			if match != tag(item.UID, item.Generation) {
				return &rejection{412, "fetch the current workload and retry with its tag"}
			}
			status = http.StatusOK
		}
		action := "Accepted"
		previousCount := item.Spec.Replicas
		if r.Method == http.MethodDelete {
			if len(body) != 0 {
				return &rejection{400, "delete takes no body"}
			}
			item.Deleted, action = true, "Retired"
		} else {
			spec, err := decodeSpec(name, body, r.Method, item.Spec)
			if err != nil {
				return err
			}
			if item.Generation != 0 && item.Spec.Kind != spec.Kind {
				return &rejection{409, "workload kind cannot change"}
			}
			if spec.Kind == cluster.Writer {
				volume := s.Volumes[spec.Volume]
				if volume == nil || (volume.UID != "" && volume.UID != item.UID) {
					return &rejection{409, "volume unavailable or already bound"}
				}
				budgetChanged := spec.CPU != item.Spec.CPU || spec.Memory != item.Spec.Memory
				if owner := s.Allocations[volume.Owner]; owner != nil && owner.Action == cluster.Stop && budgetChanged {
					return &rejection{409, "wait for the current writer stop before changing its resource budget"}
				}
				volume.UID = item.UID
			}
			item.Spec = spec
			for i := range item.WebSlots {
				if i > spec.Replicas {
					delete(item.WebSlots, i)
				}
			}
		}
		now := time.Now().UTC()
		item.Generation++
		// Scale changes demand. Only a full replacement authorizes retrying
		// a paused revision or resetting its failure budget.
		if r.Method == http.MethodPut {
			item.Paused, item.Failures, item.RetryAfter = false, 0, time.Time{}
			for i, slot := range item.WebSlots {
				slot.Failures, slot.RetryAfter = 0, time.Time{}
				item.WebSlots[i] = slot
			}
		}
		if r.Method != http.MethodPatch || item.Spec.Replicas != previousCount {
			item.Sleeping, item.LastDemand = false, now
		}
		s.Workloads[item.UID] = item
		s.Record(now, item.UID, action, fmt.Sprintf("%s generation %d", name, item.Generation), "")
		accepted = acceptance{item.UID, item.Generation}
		result, err := json.Marshal(accepted)
		if err != nil {
			return err
		}
		s.Requests[key] = cluster.Receipt{Hash: hash, Status: status, Body: string(result)}
		return nil
	})
	if err != nil && !errors.Is(err, errReplay) {
		var reject *rejection
		if errors.As(err, &reject) {
			problem(w, reject.code, reject.message)
		} else {
			problem(w, 503, "could not confirm commit, retry with the same key")
		}
		return
	}
	w.Header().Set("ETag", tag(accepted.UID, accepted.Generation))
	writeJSON(w, status, accepted)
}

// The standard struct decoder matches case-insensitively and lets a later
// field replace an earlier value. Check the keys before decoding the flat spec.
func uniqueFields(body []byte) bool {
	d := json.NewDecoder(bytes.NewReader(body))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return false
	}
	seen := map[string]bool{}
	for d.More() {
		tok, err := d.Token()
		key, ok := tok.(string)
		if err != nil || !ok || !fieldName.MatchString(key) || seen[key] {
			return false
		}
		seen[key] = true
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return false
		}
	}
	return true
}

func decodeSpec(name string, body []byte, method string, current cluster.Spec) (cluster.Spec, error) {
	// Omitting replicas must never implicitly scale a running service to zero.
	spec := cluster.Spec{Replicas: -1}
	if !uniqueFields(body) {
		return spec, &rejection{400, "expected a JSON object with unique lowercase field names"}
	}
	decode := json.NewDecoder(bytes.NewReader(body))
	decode.DisallowUnknownFields()
	if method == http.MethodPatch {
		// Fingerprint the scale request itself. Reconstructing a PUT from a
		// newer specification would change the body on a legitimate retry.
		var scale struct {
			Replicas *int `json:"replicas"`
		}
		if decode.Decode(&scale) != nil || scale.Replicas == nil || decode.Decode(new(any)) != io.EOF {
			return spec, &rejection{400, "expected a single replicas count"}
		}
		spec = current
		spec.Replicas = *scale.Replicas
	} else if decode.Decode(&spec) != nil || decode.Decode(new(any)) != io.EOF {
		return spec, &rejection{400, "expected one JSON workload specification with known fields"}
	}
	if spec.CPU < 10 || spec.CPU > 1000000 || spec.Memory < 6 || spec.Memory > 1000000 || spec.Replicas < 0 || spec.Replicas > 100 {
		return spec, &rejection{400, "CPU must be 10–1000000m, memory 6–1000000 MiB and replicas 0–100"}
	}
	if spec.Policy != "" && spec.Policy != "pack" && spec.Policy != "first" && spec.Policy != "spread" {
		return spec, &rejection{400, "unknown placement policy"}
	}
	switch spec.Kind {
	case cluster.Web:
		if name == "db" || spec.Volume != "" || (spec.Revision != "v1" && spec.Revision != "v2" && spec.Revision != "broken") {
			return spec, &rejection{400, "web requires an approved revision and no volume"}
		}
		if spec.Sleep && (name != "web" || spec.Replicas > 1) {
			return spec, &rejection{400, "idle sleep requires the single-replica web service"}
		}
	case cluster.Writer:
		if name == "web" || spec.Revision != "v1" || spec.Volume != "V1" || spec.Replicas > 1 || spec.Sleep {
			return spec, &rejection{400, "writer requires v1, V1, zero or one replica and no sleep"}
		}
	default:
		return spec, &rejection{400, "kind must be web or writer"}
	}
	return spec, nil
}
