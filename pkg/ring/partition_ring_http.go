package ring

import (
	"html/template"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/cortexproject/cortex/pkg/util"
)

const partitionPageContent = `
<!DOCTYPE html>
<html>
	<head>
		<meta charset="UTF-8">
		<title>Partition Ring Status</title>
	</head>
	<body>
		<h1>Partition Ring Status</h1>
		<p>Current time: {{ .Now }}</p>
		<p>Storage updated: {{ .StorageLastUpdated }}</p>
		<form action="" method="POST">
			<input type="hidden" name="csrf_token" value="$__CSRF_TOKEN_PLACEHOLDER__">
			<h2>Partitions</h2>
			<table width="100%" border="1">
				<thead>
					<tr>
						<th>Partition ID</th>
						<th>State</th>
						<th>State Since</th>
						<th>Active Members</th>
						<th>Members</th>
						<th>Actions</th>
					</tr>
				</thead>
				<tbody>
					{{ range $i, $p := .Partitions }}
					{{ if mod $i 2 }}
					<tr>
					{{ else }}
					<tr bgcolor="#BEBEBE">
					{{ end }}
						<td>{{ .ID }}</td>
						<td>{{ .State }}</td>
						<td>{{ .StateTimestamp }}</td>
						<td>{{ len .ActiveMembers }} / {{ len .Members }}</td>
						<td>{{ range .MemberLabels }}{{ . }} {{ end }}</td>
						{{ if .Members }}
						<td></td>
						{{ else }}
						<td><button name="delete_partition" value="{{ .ID }}" type="submit">Delete</button></td>
						{{ end }}
					</tr>
					{{ end }}
				</tbody>
			</table>
			<h2>Members</h2>
			<table width="100%" border="1">
				<thead>
					<tr>
						<th>Instance ID</th>
						<th>Availability Zone</th>
						<th>Partition</th>
						<th>State</th>
						<th>Address</th>
						<th>Registered At</th>
						<th>Last Heartbeat</th>
						<th>Actions</th>
					</tr>
				</thead>
				<tbody>
					{{ range $i, $ing := .Ingesters }}
					{{ if mod $i 2 }}
					<tr>
					{{ else }}
					<tr bgcolor="#BEBEBE">
					{{ end }}
						<td>{{ .ID }}</td>
						<td>{{ .Zone }}</td>
						<td>{{ .Partition }}</td>
						<td>{{ .State }}</td>
						<td>{{ .Address }}</td>
						<td>{{ .RegisteredTimestamp }}</td>
						<td>{{ .HeartbeatTimestamp }}</td>
						<td><button name="forget" value="{{ .ID }}" type="submit">Forget</button></td>
					</tr>
					{{ end }}
				</tbody>
			</table>
			<br>
			{{ if .ShowTokens }}
			<input type="button" value="Hide Tokens" onclick="window.location.href = '?tokens=false' " />
			{{ else }}
			<input type="button" value="Show Tokens" onclick="window.location.href = '?tokens=true'" />
			{{ end }}

			{{ if .ShowTokens }}
				{{ range $i, $p := .Partitions }}
					<h2>Partition: {{ .ID }}</h2>
					<p>
						Tokens:<br />
						{{ range $token := .Tokens }}
							{{ $token }}
						{{ end }}
					</p>
				{{ end }}
			{{ end }}
		</form>
	</body>
</html>`

var partitionPageTemplate *template.Template

func init() {
	t := template.New("webpage")
	t.Funcs(template.FuncMap{"mod": func(i, j int) bool { return i%j == 0 }})
	partitionPageTemplate = template.Must(t.Parse(partitionPageContent))
}

// partitionMemberDesc is one member of the ring. The keys shared with the
// instance ring's page carry the same meaning and format, so a tool parses both.
type partitionMemberDesc struct {
	ID                  string `json:"id"`
	State               string `json:"state"`
	Address             string `json:"address"`
	HeartbeatTimestamp  string `json:"timestamp"`
	RegisteredTimestamp string `json:"registered_timestamp"`
	Zone                string `json:"zone"`
	Partition           string `json:"partition"`
	PartitionState      string `json:"partition_state"`
}

// partitionStatusDesc is one partition of the ring. ActiveMembers are the members
// a write can use: ACTIVE, with a fresh heartbeat.
type partitionStatusDesc struct {
	ID             string   `json:"id"`
	State          string   `json:"state"`
	StateTimestamp string   `json:"state_timestamp"`
	Members        []string `json:"members"`
	ActiveMembers  []string `json:"active_members"`
	Tokens         []uint32 `json:"tokens"`

	// MemberLabels are the members as "<id> (<zone>)", for the HTML page.
	MemberLabels []string `json:"-"`
}

type partitionHTTPResponse struct {
	Ingesters          []partitionMemberDesc `json:"shards"`
	Partitions         []partitionStatusDesc `json:"partitions"`
	Now                time.Time             `json:"now"`
	StorageLastUpdated time.Time             `json:"storageLastUpdated"`
	ShowTokens         bool                  `json:"-"`
}

// ServeHTTP renders the ring's status, as JSON when the Accept header asks for it
// and as an HTML page otherwise. It only reads, so it is registered for GET; the
// page's buttons POST to PartitionRingAdmin.
func (r *PartitionRing) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	response := r.httpResponse()
	response.ShowTokens = req.URL.Query().Get("tokens") == "true"

	util.RenderHTTPResponse(w, response, partitionPageTemplate, req)
}

// httpResponse builds the ring's status under the read lock, so rendering, which
// can block on the client, happens with the lock released.
func (r *PartitionRing) httpResponse() partitionHTTPResponse {
	r.mtx.RLock()
	defer r.mtx.RUnlock()

	storageLastUpdate := r.KVClient.LastUpdateTime(r.key)

	// The members are the de-duplicated routing view, so a LEFT tombstone, an
	// excluded zone and a DELETED partition are already gone from it.
	instanceIDs := make([]string, 0, len(r.instancesByID))
	for id := range r.instancesByID {
		instanceIDs = append(instanceIDs, id)
	}
	sort.Strings(instanceIDs)

	members := make([]partitionMemberDesc, 0, len(instanceIDs))
	for _, id := range instanceIDs {
		instance := r.instancesByID[id]
		partitionID := r.partitionIDByInstance[id]

		registeredTimestamp := ""
		if instance.RegisteredTimestamp != 0 {
			registeredTimestamp = instance.GetRegisteredAt().String()
		}

		members = append(members, partitionMemberDesc{
			ID:                  id,
			State:               r.memberState(instance, storageLastUpdate),
			Address:             instance.Addr,
			HeartbeatTimestamp:  time.Unix(instance.Timestamp, 0).String(),
			RegisteredTimestamp: registeredTimestamp,
			Zone:                instance.Zone,
			Partition:           partitionID,
			PartitionState:      r.partitions[partitionID].state.String(),
		})
	}

	partitionIDs := make([]string, 0, len(r.partitions))
	for id := range r.partitions {
		partitionIDs = append(partitionIDs, id)
	}
	sortPartitionIDs(partitionIDs)

	partitions := make([]partitionStatusDesc, 0, len(partitionIDs))
	for _, id := range partitionIDs {
		p := r.partitions[id]

		memberIDs := make([]string, 0, len(p.members))
		memberLabels := make([]string, 0, len(p.members))
		activeMemberIDs := make([]string, 0, len(p.members))
		for _, m := range p.members {
			memberIDs = append(memberIDs, m.instanceID)
			memberLabels = append(memberLabels, m.instanceID+" ("+m.instance.Zone+")")
			if m.instance.IsHealthy(Write, r.cfg.HeartbeatTimeout, storageLastUpdate) {
				activeMemberIDs = append(activeMemberIDs, m.instanceID)
			}
		}

		partitions = append(partitions, partitionStatusDesc{
			ID:             id,
			State:          p.state.String(),
			StateTimestamp: time.Unix(p.stateTimestamp, 0).String(),
			Members:        memberIDs,
			ActiveMembers:  activeMemberIDs,
			Tokens:         p.tokens,
			MemberLabels:   memberLabels,
		})
	}

	return partitionHTTPResponse{
		Ingesters:          members,
		Partitions:         partitions,
		Now:                time.Now(),
		StorageLastUpdated: storageLastUpdate,
	}
}

// memberState returns the instance's state as the page reports it: its own state,
// or Unhealthy when it fails the health check the instance ring's page applies.
func (r *PartitionRing) memberState(instance InstanceDesc, storageLastUpdate time.Time) string {
	if !instance.IsHealthy(Reporting, r.cfg.HeartbeatTimeout, storageLastUpdate) {
		return unhealthy
	}
	return instance.State.String()
}

// sortPartitionIDs sorts partition IDs by the index they encode, so p-2 comes
// before p-10. An ID that doesn't parse sorts after the rest, in string order,
// so a merge from a peer that writes IDs in another form still renders.
func sortPartitionIDs(ids []string) {
	slices.SortFunc(ids, func(a, b string) int {
		indexA, errA := ParsePartitionID(a)
		indexB, errB := ParsePartitionID(b)
		switch {
		case errA != nil && errB != nil:
			return strings.Compare(a, b)
		case errA != nil:
			return 1
		case errB != nil:
			return -1
		default:
			return indexA - indexB
		}
	})
}
