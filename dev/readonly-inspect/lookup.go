package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

func placeholders(n int) string { return strings.TrimSuffix(strings.Repeat("?,", n), ",") }

// parseIDs never repeats the rejected value: it may be a pasted credential.
func parseIDs(raw string, limit int) ([]int64, error) {
	seen, ids := map[int64]bool{}, []int64{}
	for _, part := range strings.Split(raw, ",") {
		id, e := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if e != nil || id <= 0 {
			return nil, errors.New("IDs must be positive integers separated by commas")
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) > limit {
		return nil, fmt.Errorf("provide between 1 and %d IDs", limit)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}
func parseRequestIDs(raw string) ([]string, error) {
	seen, ids := map[string]bool{}, []string{}
	for _, part := range strings.Split(raw, ",") {
		id := strings.TrimSpace(part)
		valid := len(id) >= 16 && len(id) <= 128 && credential.FindString(id) == ""
		for _, r := range id {
			valid = valid && (r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-')
		}
		if !valid {
			return nil, errors.New("a Request ID has 16 to 128 letters, digits, dashes or underscores")
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) > 100 {
		return nil, errors.New("provide between 1 and 100 Request IDs")
	}
	sort.Strings(ids)
	return ids, nil
}

const channelSQL = "SELECT id, COALESCE(name,''), type, status, COALESCE(base_url,''), COALESCE(model_mapping,''), COALESCE(models,'')," +
	" COALESCE(setting,''), COALESCE(header_override,'')<>'', COALESCE(`group`,''), COALESCE(weight,0), COALESCE(priority,0)" +
	" FROM channels WHERE id IN (%s) ORDER BY id LIMIT 100"

// channels shows routing settings. The key column is never read, and only the
// proxy address is taken from the settings.
func (i *inspector) channels(ids []int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	args := make([]any, len(ids))
	for n, id := range ids {
		args[n] = id
	}
	rows, e := i.db.QueryContext(ctx, fmt.Sprintf(channelSQL, placeholders(len(ids))), args...)
	if e != nil {
		return fmt.Errorf("query channels: %w", e)
	}
	defer func() { _ = rows.Close() }()
	_, _ = fmt.Fprintln(i.out, "id\tname\ttype\tstatus\tbase_url\tmodel_mapping\tmodels\tproxy\theader_override\tgroups\tweight\tpriority")
	for rows.Next() {
		var id, kind, status, weight, priority int64
		var name, base, mapping, models, setting, groups string
		var override bool
		if e = rows.Scan(&id, &name, &kind, &status, &base, &mapping, &models, &setting, &override, &groups, &weight, &priority); e != nil {
			return fmt.Errorf("scan channel: %w", e)
		}
		_, _ = fmt.Fprintf(i.out, "%d\t%s\t%d\t%d\t%s\t%s\t%s\t%s\t%t\t%s\t%d\t%d\n", id, cell(name, nil), kind, status, cell(plainURL(base), nil),
			cell(mapping, nil), cell(models, nil), cell(proxyFromSetting(setting), nil), override, cell(groups, nil), weight, priority)
	}
	if e = rows.Err(); e != nil {
		return fmt.Errorf("iterate channels: %w", e)
	}
	return nil
}
func proxyFromSetting(setting string) string {
	var v struct {
		Proxy string `json:"proxy"`
	}
	if json.Unmarshal([]byte(setting), &v) != nil {
		return ""
	}
	return plainURL(v.Proxy)
}

const requestSQL = "SELECT request_id, created_at, type, COALESCE(channel_id,0), COALESCE(model_name,''), COALESCE(`group`,''), COALESCE(is_stream,0)," +
	" COALESCE(content,''), COALESCE(other,'') FROM logs WHERE request_id IN (%s) ORDER BY created_at, id LIMIT 1000"

func (i *inspector) requests(ids []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	args, keep := make([]any, len(ids)), map[string]bool{}
	for n, id := range ids {
		args[n], keep[id] = id, true
	}
	rows, e := i.db.QueryContext(ctx, fmt.Sprintf(requestSQL, placeholders(len(ids))), args...)
	if e != nil {
		return fmt.Errorf("query requests: %w", e)
	}
	defer func() { _ = rows.Close() }()
	_, _ = fmt.Fprintln(i.out, "request_id\tcreated_at\ttype\tchannel_id\tmodel\tgroup\tstream\trequest_path\trequest_conversion\tused_channels\tcontent")
	for rows.Next() {
		var id, model, group, content, other string
		var at, kind, channel int64
		var stream bool
		if e = rows.Scan(&id, &at, &kind, &channel, &model, &group, &stream, &content, &other); e != nil {
			return fmt.Errorf("scan request: %w", e)
		}
		path, conversion, used := safeOther(other)
		_, _ = fmt.Fprintf(i.out, "%s\t%d\t%d\t%d\t%s\t%s\t%t\t%s\t%s\t%s\t%s\n", cell(id, keep), at, kind, channel, cell(model, nil), cell(group, nil), stream,
			cell(path, nil), cell(conversion, nil), cell(used, nil), cell(content, keep))
	}
	if e = rows.Err(); e != nil {
		return fmt.Errorf("iterate requests: %w", e)
	}
	return nil
}

// safeOther takes three known fields; the rest of the metadata is not shown.
// The query string of a path is dropped because some clients put keys there.
func safeOther(other string) (path, conversion, used string) {
	var v struct {
		Path       string `json:"request_path"`
		Conversion any    `json:"request_conversion"`
		Admin      struct {
			Used any `json:"use_channel"`
		} `json:"admin_info"`
	}
	if json.Unmarshal([]byte(other), &v) != nil {
		return "", "", ""
	}
	path, _, _ = strings.Cut(v.Path, "?")
	c, _ := json.Marshal(v.Conversion)
	u, _ := json.Marshal(v.Admin.Used)
	return path, string(c), string(u)
}
